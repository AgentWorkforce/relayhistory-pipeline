# T211 P3 qualification evidence

Independent review receipt `253470537003130880` accepted the `c3c3b262` delta with no reviewer-classified P1/P2
code blocker and closed M9/M10. P2-1 remains an owner risk decision, and live eight-way `STREAMING_CH` prefetch
acceptance remains separate. Official CI is explicitly held; no CI, shadow or rollout is implied by this file.

Reviewer working evidence is retained on Dogpatch under `/tmp/t211r3` (including
`mut/M3b_abs.log`, `mut/M3e_1min_future.log`, `mut/M4_tombstone.log` and `mut/M7b_queueRecords.log`).

## Future acceptance stamps

The successor test `near-future stamps (one second and one minute ahead) fail open into a full pass` covers
both offsets. On the unmutated source it passes and proves a source read occurred.

- M3b: replacing the signed age with `Math.abs(at.getTime() - stamp.atMs)` makes the named test fail because
  `skippedBeforeRead` becomes `true`.
- M3e: changing the future rejection from `age < 0` to `age < -60_000` makes the same named test fail for the
  near-future cases.

The targeted unmutated command was:

```sh
bun test src/session-pipeline/__tests__/search-index-acceptance-skip.pglite.test.ts \
  --test-name-pattern 'future stamp|near-future|future-dated live stamp'
```

It reports 3 passed, 0 failed and 11 assertions. Each mutant was applied alone, failed the named test at the
`skippedBeforeRead` assertion, and was restored before the successor suites ran.

## Frozen post-COMMIT finalize

`HostedState.finalize` has three distinct bounds:

1. the invocation-deadline `Promise.race` bounds how long the handler waits for pool checkout, transaction start
   or a non-cooperative callback;
2. `statement_timeout` bounds PostgreSQL statements after the finalize callback starts;
3. `idle_in_transaction_session_timeout`, set to the same `min(5s, remaining deadline)` value, bounds a backend
   left idle in its transaction while a ClickHouse RPC or detached callback does not return.

The third bound releases PostgreSQL locks even after the handler has detached. It does not claim to cancel a
non-cooperative transport or bound the initial `BEGIN`/configuration statement at the server; the caller deadline
still bounds the Lambda response, and the transaction wrapper's existing timeout/cleanup remains responsible for
that earlier interval.

The targeted protection run covers deadline-before-finalize, a stalled post-COMMIT transaction, and exact timeout
propagation. It reports 3 passed, 0 failed and 15 assertions. The propagation test additionally asserts that the
finalize transaction issues `idle_in_transaction_session_timeout` with `1234ms`, the same remaining budget used by
the ClickHouse fence reads and clear.

The successor tightens that proof for M9: it asserts the complete configuration SQL, so the same `$1` remaining-
budget parameter controls both `statement_timeout` and `idle_in_transaction_session_timeout`, and asserts that this
statement precedes the first finalize advisory-lock query. A separate late-resume test enters the callback, passes
the setting and both locks, freezes its final ClickHouse marker read, lets the handler deadline expire, then resumes
the detached callback with the synthetic clock beyond the same budget. The callback performs no clear and the owed
marker remains. This is deterministic application-level late-resume evidence over PGlite; it is not evidence that
a real PostgreSQL backend released an advisory lock. Actual server lock release follows from the configured
`idle_in_transaction_session_timeout` semantics and still needs environment-backed observation if claimed as an
operational measurement.

The isolated M9 substitution changes only the idle setting to the fixed literal `60000ms` while leaving the
statement timeout on `$1`. The exact-SQL test then reports 0 passed, 1 failed and 4 assertions: it receives the fixed
literal where the remaining-budget parameter is required. The unmutated source is restored before the successor
suite and typecheck.

For M11/M12, the same test records the SQL-array index immediately before the second transaction invokes its work
callback. From that finalize-transaction boundary through and including the timeout-setting statement, it asserts
there are zero `pg_try_advisory_xact_lock` calls. It also retains the positive assertion that the first finalize lock
comes after the setting. Inserting the scope lock before the setting makes the test report 0 passed, 1 failed and 7
assertions; inserting the canonical lock there independently produces the same result. Each received the inserted
lock in `locksBeforeConfig` instead of the required empty array, and each mutant was removed before successor checks.

## Exact-head local checks

At `2026-12-01T10:43Z`, the combined affected-file command was:

```sh
bun test \
  src/session-pipeline/__tests__/search-index-acceptance-skip.pglite.test.ts \
  src/session-pipeline/__tests__/stream-protections.pglite.test.ts
```

It reports 61 passed, 0 failed and 325 assertions across two files. `bun run typecheck` then completed with exit 0,
including the pipeline, object-store, session-read-worker (3 files/143 tests) and coordination-detect package checks.
These are author-local checks, not official CI or an independent reviewer run.

## Specification corrections

The handoff introduction now scopes the `9d1adf84` provenance to the skip and staged-reconcile goldens only; retry
visibility does not inherit it. The stream-guard test inventory distinguishes real-handler SQS and scheduled cases
from narrow dependency/transaction unit checks. The hosted stream-slot introduction states that the Lambda supplies
the slot before a scope chooses whole versus streamed reading, and separates the invocation-wide batch deadline from
the remaining per-pass guards.
