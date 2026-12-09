# Rolling back H3 to H2: 96bulls 0007 (summary erase cutover) and the H3 upstream steps

Full-H2 rollback of the hosted H3 release (decision: layered-sessions-pipeline, receipt 256127339607453696).

**All four destructive steps run in ONE owner transaction** (`scripts/hoopdb-0007-rollback.ts`, built by
`src/hoopdb/rollback-0007.ts`):
- the guarded 0007 operator artifact, then the pinned upstream downs `20261208030000`, `20261208012000` and
  `20261208011000`;
- each step keeps its own guards and RESTRICT drops;
- any refusal, lock timeout or late failure (for example 2BP01 from an unexpected dependent object) rolls back all four,
  0007 included.

The single transaction is load-bearing: there is no separate dependency pre-scan. Postgres's own RESTRICT drops are the
dependency check, and the transaction makes their failure harmless.

Afterwards:
- the **H2 release's boundary wrapper** restores the function boundary (`scripts/hoopdb-release-boundary.ts refresh`);
- the **H2 image's own migrator** restores the runtime ACL and readiness (the migrator never rewrites the boundary);
- **`verify`** checks everything before any writer restarts.

The rollback transaction, the boundary refresh and the H2 migrator are separate transactions, so the whole sequence is
**not atomic**. "Recovery" below covers every state between them. Forward migration bytes and the release generation are
unchanged: nothing here is a migrator step.

Pins: H2 = `b55656d16d06c3954015af6770aefb3232f249b9` (main at H2). H3 = the exact H3 release commit being rolled back.

- **Checkouts:** check each out at its pin as a canonical worktree root (`git worktree add --detach <dir> <sha>`, then
  `bun install --frozen-lockfile` in it). The tools refuse a non-root path, a different HEAD, or tracked modifications.
- **Connections:** the owner URL goes only in `HOOPDB_OWNER_URL`, and a `bulls96_runtime` login URL only in
  `HOOPDB_RUNTIME_URL` (for `verify`), both through the environment. `verify` also needs the release's `HOOPDB_*` profile
  environment (as its migrate job: `HOOPDB_DB_MODE`, `HOOPDB_RUNTIME_ROLE=bulls96_runtime`, ...).
- **Session affinity (REQUIRED):** `HOOPDB_OWNER_URL` must reach the authoritative primary over a DIRECT,
  session-affine connection: no transaction or session pooler, e.g. not a Supabase pooler on port 6543. A pooled
  connection can return its backend to the pool still holding a session lock. `hoopdb-0007-rollback.ts` holds its
  authority witness (below) as a session lock on a dedicated connection. If that connection is lost or recycled, the
  tool reports unknown rather than guessing. `hoopdb-release-boundary.ts` also needs it: `refresh` holds the session-level
  migrator lock `pg_advisory_lock(961996,1)` across its inspections and the refresh, and `verify` proves the runtime
  connection's server with an owner-held session-level advisory lock. Run `refresh` and `verify` only over a DIRECT,
  session-affine owner connection (no transaction pooler, e.g. not a Supabase pooler on port 6543).
- **Run both tools from the H3 checkout** (`cd <H3 checkout>`). The named rollback surface and the ACL checks are its
  own (`src/hoopdb/rollback-0007.ts`); `--tree` selects whose boundary, migrator and role guard are used.

Running any of this against a real database needs Khaliq's explicit approval, a frozen release driver, and an owner
on call. Nothing here is automatic.

## When it is possible

| State of the install | Full-H2 rollback |
| --- | --- |
| H3 applied; worker transition **never selected**; only `zero_worker` receipts | Possible: steps 1-6 below |
| Worker transition selected, or any `legacy_unverified` / `erased_unverified` receipt, sweep row or outcome | **Not possible by design**: the guards refuse (55000) and nothing changes. Roll forward only. The receipts and the 90-day sweep must not be lost. |
| Any later step ledgered (a later 96bulls step, or any upstream step above the H2 tip besides 011000/012000/030000) | Roll that step back first. The single transaction refuses. |

## Sequence

1. **Quiesce, and freeze until step 6 or H3 recovery.**
   - **Writers:** scale Bob Costas (`summary-short`, `summary-long`) and Referee (`status-classify`) to zero. H3 Bob calls
     the 0007 functions, and H2 Bob writes `sessions.session_summaries` directly.
   - **H3 work-group evidence catch-up:** stop it with the session-pipeline Lambda's
     `SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED` (or the whole `searchJobs` component) set off and deployed, and no catch-up
     invocation in flight. It calls `sessions.work_group_evidence_catch_up_run_v1` and `…_catch_up_v1`, which step 2 drops.
   - **Operator erase:** no erase request (Control and Web erase actions off, the ingest erase worker at zero) and no
     worker-transition selection.
2. **The single rollback transaction**, from the H3 checkout:
   `HOOPDB_OWNER_URL=… bun scripts/hoopdb-0007-rollback.ts --tree <H3 checkout> --expect-commit <H3 sha>`
   - The pinned bytes of all four files are verified, and only their outer BEGIN/COMMIT lines are removed.
   - **Census guard first**, under the migrator lock: the complete named rollback surface (4 ledger rows and 40
     objects) is classified. Each trigger counts as present only in its exact reviewed, unqualified shape: relation,
     function, ENABLED, events and level, no WHEN predicate, no UPDATE OF column list, no arguments, not a constraint
     trigger. Any trigger of that name anywhere, enabled or not, is a trace. Complete (every item
     exactly present) proceeds. Absent (no trace at all) is the no-op (`already_rolled_back`). Anything else refuses
     (55000, "surface is partial", listing what is missing): for example a surviving gate function, a disabled,
     conditional or mis-bound gate, or a same-named trigger on another relation.
   - Locks: the migrator lock (961996,1), GLOBAL (961996,50000) EXCLUSIVE, ACCESS EXCLUSIVE on `session_summaries` and
     `session_verdicts`, and each down's own locks, all with `lock_timeout 5s`. An open writer times it out and nothing
     changes.
   - Up-front guards in the artifact, for clear 55000 refusals before any drop:
     - the 0007 row and its sha256 (`e51b7d32…`)
     - no later 96bulls step
     - exactly 7 objects
     - exactly one marker row
     - the exact upstream suffix above the ledgered H2 tip `20261208010000` (only 011000, 012000 and 030000, so an
       intermediate `20261208020000` refuses)
     - the three downs' applied checksums (`32052f12…`, `fb39253b…`, `d3883656…`)
     - every object they drop exists
     - the 030000 data guard and the predicates of the constraints it re-adds
   - Removes everything H3 added:
     - 0007's triggers, gate function, runtime view, 3 definer functions and ledger row
     - the 030000, 012000 and 011000 objects and ledger rows (by their own reviewed downs)
   - Sets the readiness marker to **pending** (exactly one row).
   - **Authority witness first.** Before anything else the tool opens a dedicated witness connection W. In one
     statement W takes a session advisory lock on a fresh random key and reports its own backend (pid, exact start,
     unique tag) and cluster. W holds the lock until the final readback. Every later statement (the starting readback,
     the identity check inside the rollback transaction, every transaction-status read, the final readback) proves IN
     THE SAME STATEMENT that this exact lock is granted to exactly W's backend on the server answering it. Locks live in
     server memory, so a physically copied or promoted server, a standby or another cluster never holds it, even with an
     identical system identifier, start time and oids. If W is lost or recycled the lock is gone. Either way the outcome
     is unknown. No witness at the start: nothing attempted (exit 2).
   - The rollback transaction is opened FIRST. Inside it, before any rollback statement, the tool sets a unique
     `application_name` (`SET LOCAL`) and verifies its own identity: the transaction id (`txid_current()`, the
     settlement witness), its XID namespace and authority (`pg_control_system().system_identifier`, a PRIMARY:
     `pg_is_in_recovery()` false, the postmaster's exact start instant as restart evidence, the database oid), plus
     `pid`, the exact backend start as epoch microseconds and the tag (diagnostics). The cluster and database must equal
     those of the starting readback. That is the very transaction running the downs, even behind a transaction pooler.
     Without a verified identity, without the witness lock on that server, or on another cluster/database, the
     transaction is rolled back and nothing else is
     sent (exit 2). The owner must be able to read `pg_control_system()`; if it cannot, the tool stops at the starting
     readback with nothing attempted (exit 2).
   - The outcome comes from a **settled readback** after the transaction, never from the error alone. A fresh
     connection waits until that exact TRANSACTION is no longer in progress: `txid_status(xid)` is `committed` or
     `aborted`, up to 60 s, whether or not its backend stays open behind a pooler. Not observable (NULL) or still in
     progress means unknown. XIDs are cluster-local, so every status read and the readback prove, in the same
     statement, that they ran on the witnessed authority (W's lock held by W's backend) and on the rollback
     transaction's primary (same system identifier, not in recovery, same postmaster start, same database). Any mismatch (another cluster behind the same URL, even one with an identical
     start time and database oid; a standby; a restart or failover) or an unavailable value means unknown. Then, in ONE transaction, it takes the migrator lock and reads
     the surface, the 4 ledger rows and the marker in ONE statement. The settled status must agree with that readback: committed means rolled
     back; aborted means refused or the no-op; anything else is unknown. Every output carries `rollback_backend` (the
     verified identity, with `xid`) and `rollback_txn_status`:
     - exit 0: `rolled_back` (surface absent, marker pending), or `already_rolled_back` (absent before and after,
       nothing changed). A `note` says when the client saw an error but the readback shows the rollback committed.
     - exit 3: `refused_unchanged`: the surface was COMPLETE before and nothing changed (H3 intact). Read the error, fix
       the cause (or abort, see "Recovery"), then re-run.
     - exit 5: `refused_not_h3`: nothing changed, but the surface was ALREADY partial (or absent) before this run. This
       is NOT an intact H3. Stop: manual review with the erase owner.
     - exit 4: `unknown`: not settled (the rollback backend is still alive), the readback failed, or any other state.
       **Stop**; do not start steps 3-6 or a return to H3 until it is reconciled by hand (see "Recovery").
3. **The H2 function boundary**, before the H2 migrator. The standard migrator never rewrites
   `hoopdb_boundary.sessions_function_boundary()`, so after step 2 it still carries the H3 allowlist, and in event-trigger
   mode the H2 migrator refuses `function_boundary_unproven`. Apply the H2 release's reviewed wrapper:
   ```
   HOOPDB_OWNER_URL=… bun scripts/hoopdb-release-boundary.ts refresh \
     --tree <H2 checkout> --expect-commit b55656d16d06c3954015af6770aefb3232f249b9 \
     --from-tree <H3 checkout> --from-commit <H3 sha>
   ```
   Under the migrator lock it proves the current boundary is exactly the H3 release's reviewed body (the H3 tree's own
   inspection reports `prosrc_exact`). Then the H2 tree's `refreshReleaseBoundary` replaces it. Pipeline-3's PG16 measured
   H3 `782d2cb8…` changing to H2 `ce11ddb6…`.
4. **The H2 image's migrator** (the normal migrate job of the H2 release). It re-grants the runtime role
   `session_summaries` SELECT/INSERT/UPDATE/DELETE and marks readiness PASS at the H2 generation (`6d6890ec…`).
5. **Verify H2**, before ANY writer or H2 image starts. This is the full check, never the marker or boundary body alone:
   ```
   HOOPDB_OWNER_URL=… HOOPDB_RUNTIME_URL=… bun scripts/hoopdb-release-boundary.ts verify \
     --tree <H2 checkout> --expect-commit b55656d16d06c3954015af6770aefb3232f249b9 --expect h2
   ```
   It checks:
   - the H2 tree's exact reviewed boundary (`verifyReleaseBoundary`)
   - the marker PASS at the H2 tree's generation
   - readiness for the H2 expected schema through a **genuine runtime login**: `session_user` = `current_user` =
     `bulls96_runtime`, proven to reach the same server and database as the owner connection (an owner-held random
     advisory lock the runtime connection must see)
   - the complete named rollback surface ABSENT: no trace of any of the 44 items (any trigger of a listed name,
     anywhere, counts)
   - the runtime summary ACL exactly, excess included: S/I/U/D on `session_summaries` and no TRUNCATE/REFERENCES/TRIGGER
   - the H2 release's own runtime role guard (`runtimeRoleViolations`: exact approved grants on the full schema)
6. **H2 images back in** (Bob, Referee, then the rest), and unfreeze.

## Readiness marker: pending is not verified H2

| Marker | Meaning |
| --- | --- |
| `pass` at `96300ff9…` (H3), 0007 present | H3, before the rollback |
| `pending` at `96300ff9…` | Step 2 committed. H2 is **not** verified yet. |
| `pending` at `6d6890ec…` | The H2 migrator is running or failed (step 4) |
| `pass` at `6d6890ec…` | Readiness passed. Still run step 5 before any writer starts. |

The marker alone never proves the schema state. Only step 5 does.

## Recovery

| Observed state | Meaning | Action |
| --- | --- | --- |
| Step 2 exited 4 (`unknown`) | Not settled, the readback failed (connect included), or a state the tool cannot classify | Stop. If the output's `authority_witness` lock is gone (the tool exited, or W was lost), there is no live witness: settle only on a server you have verified out of band is the authoritative primary, never through a route that could reach a copy. First settle, ON the printed `rollback_backend.cluster` (check `pg_control_system().system_identifier`, `pg_is_in_recovery()` = false, `pg_postmaster_start_time()` and the database oid in the same statement): `SELECT txid_status(<rollback_backend.xid>)` must be `committed` or `aborted` (still `in progress`: find that transaction's backend in `pg_stat_activity` by the printed `pid`/`backend_start_us` and end it only after review; NULL: not observable, reconcile from the catalog alone with the erase owner). Then, in one transaction under `pg_advisory_xact_lock(961996,1)`, re-read with one statement (`READBACK_SQL`): the census (`SURFACE_CENSUS_SQL` in `src/hoopdb/rollback-0007.ts`), the 4 ledger rows and the marker. Complete with the marker unchanged: as exit 3. Absent with the marker pending: as `rolled_back`. Anything else: manual review with the erase owner. |
| Step 2 exited 5 (`refused_not_h3`) | Nothing changed, but the surface was already partial (or absent) before this run | Stop. This is not an intact H3: do not unfreeze on it. Manual review with the erase owner. |
| Step 2 exited 3 | Refused or failed; the readback proves nothing changed (H3 intact, marker unchanged) | Read the error. A "roll forward only" refusal means abort: H3 stays, so run `verify --expect h3` and unfreeze. A lock timeout means re-check quiescence and re-run. 2BP01 names a foreign dependent object: review it with the erase owner, never CASCADE. |
| Step 2 committed (`rolled_back`), boundary still H3 | Steps 3-5 pending | Step 3, then 4, then 5 |
| Boundary H2, marker pending | Step 4 pending or failed | Step 4, then 5 |
| Marker `pass` at `6d6890ec…` | Steps 3-4 done | Step 5, then 6 |
| A 0007 object without its ledger row, or a partial object set | Foreign or partial state, not produced by these tools | Stop. Manual review with the erase owner. |

**Return to H3** (abandon after step 2, or later):
1. If step 3 ran, the boundary is H2's. Apply the H3 release's wrapper first:
   `bun scripts/hoopdb-release-boundary.ts refresh --tree <H3 checkout> --expect-commit <H3 sha> --from-tree <H2 checkout> --from-commit b55656d16d06c3954015af6770aefb3232f249b9`.
   In event-trigger mode the H3 migrator refuses on the H2 boundary.
2. Run the H3 image's migrator. It re-applies everything step 2 removed and marks PASS at `96300ff9…`.
3. Run `verify --tree <H3 checkout> --expect-commit <H3 sha> --expect h3`. It checks the H3 boundary, the marker, and
   readiness via the genuine runtime login; the complete named surface PRESENT (all 44, relation-qualified); the exact
   H3 ACL, excess included (nothing on `session_summaries`, exactly SELECT on the runtime view, EXECUTE on the 3 0007
   functions); and the H3 release's own runtime role guard.

Every restart-to-writers path, to H2 or to H3, runs the full `verify` first.

## Evidence

- In-tree (synthetic PGlite, the real migrators of both trees), in `src/hoopdb/__tests__/migration-target.pglite.test.ts`:
  - "real tree (hosted, …): full-H2 rollback…", in both profiles (global-default-revoke and event-trigger):
    - the setup is a Supabase-shaped hosted DB: the reviewed boundary bootstrap, `bulls96_runtime`, an owner-scoped
      default revoke
    - the H2 install, then the H3 release (the H3 wrapper, then the H3 migrator)
    - the SINGLE rollback transaction, then the pinned H2 wrapper and the original H2 migrator (main `b55656d1`, from a
      temporary worktree): catalog parity with a fresh pure-H2 reference (`hoopdb_boundary` and event triggers included)
    - non-null exact H2 and H3 boundaries
    - the event-trigger pre-refresh refusal
    - a repeat is the census guard's no-op with zero change
    - `verify` in both directions (the surface, the exact ACL, each release's own role guard), with an excess TRUNCATE
      failing h2 and a missing 0007 trigger failing h3
    - the H3 return equals the original H3
  - "… (recovery): abandon after the H2 boundary refresh committed…", in both profiles.
  - "the 0007 rollback … proves the whole path eligible first…": 55000 refusals with zero change for a wrong checksum,
    a later 96bulls step, a later or intermediate (`20261208020000`) upstream step, a down checksum, a missing marker row,
    a selected worker transition; and partial surfaces (a missing catch-up health table, a missing ledger row, a missing
    trigger even with a same-named one on another relation). Dependent views on a 012000
    table, on a 030000-dropped column, and on the 0007 view each fail 2BP01 INSIDE the single transaction, rolling back
    all four steps with zero change.
  - "the 0007 rollback census guard …": a complete rollback, the no-op only for a fully absent surface, a surviving gate
    function refuses, and a same-named trigger on another relation does not count.
- `src/hoopdb/__tests__/rollback-0007.test.ts`: the transaction builder (the exact bytes, one outer transaction, the
  census guard first, the order), the 44-item surface, and the tool's verdicts from the reconciliation readback.
- Real PG16: pipeline-3's disposable gate. It is the only place `scripts/hoopdb-0007-rollback.ts` and
  `scripts/hoopdb-release-boundary.ts` run against a real `pg` connection.
