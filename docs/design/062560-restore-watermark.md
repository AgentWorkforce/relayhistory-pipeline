# 062560: `cutover_restore_watermark` (T192 reader restore). Design and offline proof

Lander 465909dea960. Reader owner: sessions-partial-canonical (review 674e848a2b3b, agreed in 249e842cdae7). This is
062560 design SQL only: no numbered migration, live grant, apply, dispatch or enrollment. It is separate from the T97
verifier token fix (review/w2-accepted-stage-verifier).

## The interface

`sessions.cutover_restore_watermark(p_org text, p_request_sha256 text) RETURNS (state, watermark_sha256, count, covered, in_flight)`

- `state`: `current`, or `stale` when `p_request_sha256` does not name the org's latest hold.
- `watermark_sha256` and `count`: the JCS digest of the org's sorted 062340 row_ids at or after the current
  enrollment's bound fence, and their number.
- `covered`: whether that set is proven complete.
- `in_flight`: whether an erasure write of the org is uncommitted right now.

The reader asks twice, in fresh statements: before its reads, and after them before release. It serves only if both
answers carry an identical watermark and count, with covered = true and in_flight = false.
- in_flight gives 503 (retry).
- covered = false gives 409.
- A failure gives 503.

## Conditions recorded (in the design SQL as well)

- **(i) The current enrollment.** `p_request_sha256` must name the latest hold, else `stale`. `fence_at` comes from
  that hold's 062340 binding row.
- **(ii) The digest.** It is the sha256 of the JCS array of the lowercase uuid strings, sorted by memcmp (COLLATE "C"
  over ASCII). The empty set is `[]`. The count is returned.
- **(iii) The dependency.** The function depends on 062560's forward row_id. Until 062560 lands it does not exist,
  and the restore path stays disabled.
- **(iv) Grants.** EXECUTE for `bulls96_read_api` only. The helper `cutover_hold_key_holders` stays owner-only.

`covered = false` when any of these holds:
- no binding row;
- coverage does not reach the fence;
- 062340's `recording()` or 062560's `cutover_scope_recording()` is broken;
- an unidentified (row_id NULL) row is in the window.

The watermark is ORG-scoped: any history row of the org moves it. Scoped revocation is not reused.

## An uncommitted erase, despite MVCC, and the ordering guarantee

- **Detection.** An uncommitted erase's history row is invisible to other snapshots. Its 062340 recorder, though,
  holds the org's hold key SHARED until the writer's transaction ends. `in_flight` reads that from `pg_locks`: an
  advisory lock, granted, held by another backend, with the bigint key split into classid (high 32 bits) and objid
  (low 32 bits), objsubid 1.
- **Lock first, then a later snapshot.** The function is VOLATILE, and READ COMMITTED is enforced (40001 otherwise).
  Step 1 reads `pg_locks`. A LATER statement, so a later snapshot, reads the set. At commit, PostgreSQL makes a
  transaction visible before it releases its locks. So an erase whose lock is not seen in step 1 has either already
  committed, and is in the set, or takes the key after step 1.
- **An erase beginning after the final check.** The second ask is the linearization point. An erase that takes the key
  after it is ordered after the read. Serving falls within the accepted "last verdict to external send" interval
  (lander c87b55a16c86).
- **False positives.** Other holders of the key (062320's `_check` SHARED, the lifecycle EXCLUSIVE) also give
  `in_flight`. That costs availability (a 503 and a retry), never safety.

## Evidence: EXECUTED vs EXPECTED

**Executed here (PGlite, every migration plus the design):** cutover-effects-design.pglite, the "cutover_restore_watermark" block, 4 tests, all passing:
- the empty set hashes `[]`; erasures advance the count and the digest, with the exact JCS bytes recomputed; a scoped
  erase of another session moves the watermark; another org's row does not;
- a stale request, including the old request after a G+1 install;
- `covered = false` for: no binding, a coverage gap, a disabled 062560 companion, a disabled 062340 recorder, an
  unidentified legacy row;
- the advisory-key mapping matches `pg_locks` exactly; the caller's own holding is excluded; REPEATABLE READ gives
  40001; NULLs give 22004; the read role executes the function but not the helper (42501).

**Expected, NOT executed (no PostgreSQL available here; a claim-ci PG17 lane):** cutover-effects-design.postgres.test.ts case 7, an independent two-session interleaving:
- a passing control;
- session A erases and stays uncommitted: `in_flight = true` with the watermark unchanged (MVCC);
- A commits: `in_flight = false`, count + 1, a new watermark;
- session B erases and rolls back: `in_flight` while it is open, then the watermark is unchanged;
- a coverage gap gives `covered = false`.

**Gaps:**
- The lock-first ordering is argued from PostgreSQL's commit order (visible before the locks are released). No
  executed test proves it under a race. PGlite has one backend, so `in_flight = true` can only be exercised on PG17.
- The PG17 cases have not been run.
