# 062560: scoped revocation (design checkpoint; no placement, no migration)

This design addresses lander ruling 648b1ec42fb6. The proof at 76fe99b2 shows a regression: erasing session `a` also revokes
the adopted session `b` in the same org. That happens because 062340's history is scoped only to the org (option i). This
design scopes **revocation** so that `b` stays readable, while every ambiguous or unexplained erase still revokes the whole
org, as it does today.

## What stays unchanged

- 062340's bytes, its recorders, its history shape, its release accounting and its replay barrier inputs.
- The direct replay barrier (`refused_stale_claim`) stays per history row and org-wide. It is conservative.
- The write-side refusals stay org-wide (`refused_erased` at publish, commit, prepare and activate). An unrelated erase
  delays a write, and the write is retried with a new bound. It never admits an unverified write.

## What is added (062560 objects only)

1. `sessions.cutover_erasure_scopes` (insert-only, the 062340 guard pattern). Each row binds to EXACTLY ONE 062340
   history row:
   - `row_id uuid PRIMARY KEY` is the history row's own `row_id`. The PRIMARY KEY means one scope per history row,
     never two.
   - `scope_kind` is `session`, `user` or `org`.
   - The scope columns are `workspace_id, user_id, origin_id, source_kind, session_id, session_id2`, NULL where the
     source has no such column.
2. A companion trigger `cutover_erasure_scope_record` on each of the 15 sources. It has its own name and never reuses
   062340's (062340 owner 883ae0fe15e8 (a)).
   - It is a `CONSTRAINT TRIGGER ... AFTER INSERT OR UPDATE OR DELETE ... DEFERRABLE INITIALLY DEFERRED FOR EACH ROW`.
   - It fires at the writer's COMMIT, after every history row of that transaction exists, so it never relies on trigger
     name order ((d)).
   - For each org the event names (OLD and NEW, like the recorder), it binds its scope to one history row of
     `(org, own xid, TG_TABLE_NAME, TG_OP)` that has no scope yet. Rows in a group are indistinguishable, so any unbound
     one is equivalent.
   - If it finds none (for example, a writer ran `SET CONSTRAINTS ALL IMMEDIATE` and it fired before the recorder), it
     writes nothing, and the event's history row stays unbound and revokes the org.
   - It NEVER raises: its body catches every error and writes nothing ((b)), because erasure writes must never be
     refused (062320). Odd data (NULL or unmapped columns, an unknown op, or an UPDATE whose OLD and NEW scopes differ)
     is recorded as `org`.
3. **Revocation (the verdict and adopt only).** Effect `e` is revoked by a history row `h` of the org that is not
   visible in `e.published_snapshot`, UNLESS `h` has a bound scope row (`s.row_id = h.row_id`) that is not `org` and
   does not cover `e`:
   - `user` covers `(workspace_id, user_id)`.
   - `session` covers `(workspace_id, source_kind, session_id)`. It is narrowed by `user_id` and `origin_id` where the
     source has them, and `session_id2` also matches.
   - A scope with no source (`session_analysis_purge_fences`) covers that session id under every source.
4. **Integrity, read at every verdict and adopt.**
   - The scoped path is used only while BOTH recorders are intact:
     - 062340's `recording()` is true;
     - `cutover_scope_recording()` is true: all 15 companion triggers are present and enabled, and their pg_trigger
       rows' xmin equals 062560's apply xid, recorded in a 062560 apply row. That is the same technique as 062340's
       `recording()`.
   - Otherwise every effect of the org with any history row after its snapshot is revoked: today's org-wide rule.
   - If `recording()` is false, the verdict also closes the org (`stale`), because erasures may be missing from the
     history altogether.

## Why a companion-only event can never offset a history-only event (lander d10606309688)

The binding is per row, not per group count, so nothing can cancel anything else out:

- **A history-only row** (an owner INSERT straight into the history, or a row whose companion did not run) has no bound
  scope, so it revokes the org.
- Without a change to the trigger catalog, companion events match recorder events one for one: both fire per org named
  by OLD/NEW. So a companion-only event exists only if 062340's recorder was disabled, which `recording()` detects
  permanently, or if the owner forges a scope row. That forged row is refused by the PRIMARY KEY once the real
  companion has bound the row at commit. To bind first, the owner would have to be inside the writer's own transaction,
  which is out of model.
- **A companion-only event** (the 062340 recorder disabled while the companion still runs) finds no unbound row of its
  own event to bind to:
  - It writes nothing; its write has no history row. That under-recording is 062340's own disarm case. 062340's
    `recording()` turns false permanently, because a disable or enable rewrites the pg_trigger row's xmin. The verdict
    then closes the org.
  - It binds to an earlier unbound history-only row of the same group in the same transaction. Then that history row
    carries the real write's TRUE scope: the real erase is represented with its actual scope, which only revokes what
    that erase covers.
  - It binds to the event's own row while an earlier owner row stays unbound. That row then revokes the org.
  - It is mixed with a real erase whose companion was disabled, in the same group and transaction. That is the true
    offset case: a's scope binds to b's history row and would hide b's erase. It requires disabling triggers, which
    rewrites pg_trigger xmin, so `recording()` and/or `cutover_scope_recording()` are false from then on. Both are
    checked at EVERY verdict and adopt, so the org falls back to the org-wide rule, or is closed. Re-enabling never
    restores them.
- **Disabling and re-enabling the companion trigger** (or dropping and recreating it) rewrites its pg_trigger row, so
  `cutover_scope_recording()` is false from then on and the org-wide rule applies. During the disabled interval the
  history rows are unbound anyway, so they revoke the org.
- **A forged scope row by the owner** can only bind to an existing history `row_id`. That id is a random uuid assigned
  inside the recorder's INSERT, so it cannot be known before it exists. Once the real companion has bound it, the
  primary key refuses a second binding. Forging a scope for a row the owner inserted themselves can only ADD
  revocation: a fake erase revokes what it names.
- **Out of model**, as stated by 062340:
  - an owner `CREATE OR REPLACE` of either trigger function;
  - superuser `session_replication_role`;
  - an owner writing scope rows inside the writer's own transaction between the recorder and the companion, which
    needs code inside the trigger chain.

## What the proof must cover for this

- An owner history INSERT inside a covered window revokes `b`. That INSERT can be in its own transaction, or in the
  same transaction as `a`'s erase, before it and after it.
- With the companion disabled, an erase of `a` leaves `b`'s verdict revoked. That holds while the companion is disabled
  and after it is re-enabled (the xmin moved).
- With 062340's recorder disabled, the verdict is closed for the org.
- An UPDATE of a source row whose scope moves between sessions is recorded as `org`.
- A second binding of the same `row_id` is refused.

## Availability cost of the org-wide write side (fence owner 79488c668810)

- **Writes.** An unrelated erase in an enrolled org makes in-flight direct writes `refused_erased`, or
  `refused_stale_claim` until a NEW claim takes a fresh bound and the fence applies the erase. It does the same to drain
  publish and commit.
- **Retry.** That is a retry loop on the consumer. A retry succeeds unless another erase of the same org lands
  between its bound and its activation, so it livelocks only under continuous erasure of one org.
- **The bound** on that loop is the direct writer's retry and backoff policy (the claim's 503 and its client retry,
  deliver.ts). That is sessions-s3-admission-fence's contract to state, and the runtime qualification must exercise it
  (lander 3b01161fab87).

## The cursor test

The C3 proof's "next page" is a REPEATED canonicalSnapshot read. The real issued-cursor test, where a cursor issued
before the erase is presented after it, is a separate test on sessions-partial-canonical's cursor route. It is not
replaced by the repeated read.

## Scope per source (062340 owner 883ae0fe15e8 (2); unconfirmed sources stay org in the first implementation)

| source | scope | covers |
|---|---|---|
| upload_deletions, ingest_frozen_source_deletions | session | (ws, user, origin, source, session_id) |
| upload_erasure_rearm | session | (ws, user, origin, source, session_id); machine_id ignored |
| session_erasure_fences, session_erasure_receipts, session_erasure_events, session_erasure_runs | session (operator erase) | (ws, source, session_id), every user and origin |
| upload_resets, operator_user_erasures, session_analysis_purge_authority, ingest_frozen_source_resets | user | (ws, user) |
| session_erasure_scopes | org | target_session_id space unconfirmed |
| session_erasure_writes | org | no session columns |
| session_analysis_purge_fences | org | analysis session-id space unconfirmed (no source) |
| relayfacts_erasure_fences | org | relayfacts owner to confirm the space |

Org-wide only over-revokes, which fails closed. A source moves to a narrower scope only after its owner confirms the
identity space, and that move is a later reviewed delta.

The verdict signature for readers is unchanged since 7dd1a9d1: `cutover_effect_verdict(org, request_sha256,
chunk_keys[])`. Every existing effect is `stale` unless `request_sha256` names the org's LATEST hold (live or released:
after the bridge there is no live hold).

## Proof plan (PGlite with the real 062340; then the C3 route)

- The C3 regression at 76fe99b2 flips. `a` is erased during an awaited read and gives 404 terminally on the first page and
  the next one. Adopted `b` is **served**, and the other-org control `c` is served.
- A user-scope erase (`upload_resets` for `b`'s user) revokes `b`.
- The org-recorded sources (`session_erasure_scopes`, `session_erasure_writes`, `session_analysis_purge_fences`,
  `relayfacts_erasure_fences`) revoke `b` even when they name `a`.
- An operator session erase of `(ws, source, a)` revokes `a` for every user and origin, and not `b`.
- 062340's `recording()` stays TRUE after 062560's up and after its down (062340 owner request).
- Through the C3 route: a pre-062560 history row, or a disabled companion trigger, inside the window still revokes `b`
  (404). That keeps the regression pinning fail-closed, as the fence owner asked. The assertion on `a` (404 on the first
  and the next page) is unchanged.
- A shared xid carrying two erasures (`a` and `b`) revokes both. One xid carrying an erasure of `a` plus a scope-less
  row revokes the org.
- Mutations: removing the row_id binding (matching by group instead) must make the offset cases fail. Removing
  `cutover_scope_recording()` must make the disable/re-enable case fail.

## Questions for the 062340 owner (sessions-authority-evidence) before implementing

1. Do 062340's guards accept extra `AFTER ROW` triggers on the 15 sources? This covers `recording()` (the xmin check on
   its own trigger rows), the source-list test, and any shape check over the sources' triggers. If they don't, is a
   different capture point acceptable?
2. For each source, is `session_id` the ingest session id (the same identity space as `upload_deletions.session_id`)?
   Which sources should be recorded as `org` instead?

## Implementation status (offline design SQL and proof; no placement)

These are in `docs/design/062560-cutover-effect-visibility.sql`:
- `cutover_erasure_scopes`, with the PRIMARY KEY on `row_id`. It is immutable.
- `cutover_scope_apply`, which holds the fingerprint xid.
- `cutover_scope_of`, the 062340 owner's mapping.
- The deferred constraint trigger `cutover_erasure_scope_record` on the 15 sources, which never raises.
- `cutover_scope_recording()`.
- `cutover_effect_revoked()`, used by the verdict and by adopt. A broken 062340 `recording()` closes the org.

The down drops all of them.

**Found while building it:** PL/pgSQL does not short-circuit a field of an unassigned record. The companion's catch-all
turned that bug into "unbound, so revoke the org". So the fail-closed path held even for a bug in the companion itself.
**The proof:**
- `cutover-effects-design.pglite`: 35 pass. Seven of those cases are scoped revocation:
  - 062340's `recording()` true after the up; one scope per history row; a double binding refused (23505);
  - scopes are immutable;
  - the mapping: another session or user survives, and the same session, its user, or an operator erase revokes;
  - org-recorded sources revoke;
  - an owner history insert, an UPDATE that moves the scope, and a shared xid with an unbound row all revoke;
  - a failing scope write still commits the erase, which then revokes;
  - a disabled-then-re-enabled companion falls back to org-wide, and a disabled 062340 recorder closes the org;
  - the write side stays org-wide.
- The rollback chain asserts that `recording()` is true after 062560's down, and that both fingerprints are true after
  the reapply.
- `w2-continuity-c3.pglite`: 6 pass.
  - The FINDING is flipped: `b` is served after `a`'s erase, and revoked by its own erase.
  - The `a` assertion is unchanged.
  - New: a user-scope erase, a disabled-then-re-enabled companion, and an owner history row each revoke `b` through
    the route.
- Mutations:
  - Fingerprint always true: the re-enable case fails.
  - Unbound rows ignored: the owner-insert / shared-xid case and the failing-scope-write case fail.

**Not run:** the PostgreSQL 17 suite (claim-ci).

## Commit-time safety: erase progress (062340 owner 94ddfc7bd4a2 / b8e0e92f587a; lander e9840e7f5daa, 6b59cf49ed21, dc3841c92115; fence owner edccc265b523)

The r5 FINDING (accepted): the companion's INSERT asks for ROW EXCLUSIVE on its own table. That conflicts with a held
SHARE or stronger lock, and an exception handler cannot stop the wait. So r5 could stall an erasure's COMMIT.

The successor (r6):

- **The lock is the first action, with NOWAIT.** The companion requests ROW EXCLUSIVE on `cutover_erasure_scopes` with
  `NOWAIT` before anything else, on every row.
  - Once granted, the lock is held to the end of the transaction, so repeat requests and the INSERT are granted at once.
  - If refused, it catches ONLY `lock_not_available` and sets the transaction-local flag `cutover.scope_degraded`.
    Every later row of that transaction then returns at once. So the trigger adds no lock wait, whatever the row count,
    and there is no per-lock timeout to accumulate.
  - A caller that sets the flag itself only makes its own events unbound: permission to fail closed, nothing more.
- **Remaining waits, audited:**
  - The scope row's key is the writer's own history `row_id`, which no other transaction can insert, so there is no
    unique-key or tuple wait.
  - The companion reads only history rows of its own xid.
  - Reading the history needs ACCESS SHARE. Only an ACCESS EXCLUSIVE holder blocks that, and such a holder blocks
    062340's own recorder first, so no wait is added beyond 062340's.
  - Index page latches are LWLocks, not lock-manager waits.
  - The claim is limited to what is tested: a conflicting relation lock on the scope table.
- **Cancellation is preserved.** PL/pgSQL `WHEN OTHERS` does not match `query_canceled` or `assert_failure`, and admin
  shutdown is FATAL. Nothing catches cancellation, and no `statement_timeout` is used.
- **Both constraint modes give the same progress guarantee.** Under `SET CONSTRAINTS ALL IMMEDIATE` the companion fires
  at statement end, possibly before the recorder row exists. That event stays unbound, which is fail closed.
- **Alerting (corrected; lander a3040c2f43b0).** The authority for missed bindings is the DURABLE count
  `cutover_scope_unbound(org)`: unbound history rows since the org's latest bound fence.
  - The monitor ALARMS on any non-zero count inside an enrolled org's window, not on a trend (fence owner, 062340
    owner).
  - The function is OWNER-ONLY in this design. It is SECURITY DEFINER over an arbitrary org, so runtime monitor access
    needs a named principal and scope approved before placement.
  - The `WARNING cutover_scope_unbound` log is best-effort only. A contended transaction logs once, at the refused lock,
    and its later rows skip silently. A transaction whose flag was already set, including by the caller, logs nothing.
- **The degraded flag is an availability lever, not a visibility one.** `cutover.scope_degraded` is a custom GUC that
  any session can set, the runtime role included. It can only make that writer's own events unbound, so its own org
  revokes. It can never keep anything visible. The durable count detects it.
- **Maintenance on `cutover_erasure_scopes`** (LOCK, VACUUM FULL, CLUSTER, ALTER, REINDEX) degrades scoped revocation to
  org-wide while it runs. It never blocks erasures. The table is owner-only.

PG17 acceptance, in `cutover-effects-design.postgres.test.ts`. It has NOT been run here; it is for a claim-ci lane:
- **6a / 6b.** Conn A holds `LOCK cutover_erasure_scopes IN SHARE MODE` throughout. Conn B commits a 50-row erase in
  ONE transaction, under DEFERRED and under IMMEDIATE.
  - The deterministic witness is B's COMMIT returning while A still holds the lock. An independent connection then sees
    all 50 source rows and 50 history rows durable, with 0 bound and `cutover_scope_unbound = 50`.
  - Then A releases, and the verdict says revoked.
- **6c.** The mutation, in the disposable database only: the function without `NOWAIT`. B's COMMIT is then blocked by
  A's pid (pg_blocking_pids). `pg_cancel_backend` still aborts it with 57014, and the erase is not committed.

PGlite: the immediate-mode case commits and stays fail closed (it was unbound, so it revokes). A caller-set degraded
flag leaves its own events unbound and the monitor counts them.

Test-only note (062340 owner 83813c385193): the PG17 suite compares a source row's 32-bit `xmin` with the history's
`xid8`. That holds only at xid epoch 0, which a disposable cluster always is. The design itself never compares a 32-bit
xmin with an xid8, because the history carries its own xid8.
