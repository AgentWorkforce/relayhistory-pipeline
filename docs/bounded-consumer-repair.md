# Bounded self-host consumer repair

`CONSUMER_BOUNDED_REPAIR_ENABLED=true` opts the existing self-host consumer into
bounded repair scheduling. Unset, empty or `false` retains the existing
reconcile/freshness tick. Other values fail startup when the consumer is enabled.
The reconcile cadence remains controlled by `CONSUMER_RECONCILE_EVERY_SECONDS`
or its existing minutes fallback. No flag is activated by this change.

Each turn lists at most one object-store page (at most 1000 returned objects),
visits at most 32 distinct known manifest keys, then executes at most one
session scope with at most 16 keys. Pointer indexing and search complete for
that selected scope before another scope is started. Current pointer/sibling,
privacy, revision, canonical source and search publication guards remain the
existing guarded consumer path. Busy, partial and explicit
`directory_event_sources_changed` outcomes remain durable retry work, including
a source-change refusal with no `partial` flag. Other incomplete outcomes retain
their existing policy; canonical alias or privacy refusals do not acquire a new
retry merely because `complete` is false. Existing retry caps and backoff apply.

These are work-count limits, not a wall-clock SLO. Discovery LIST/HEAD and its
credential fetches have cancellable 5-second HTTP request/body limits and a
15-second discovery signal; no non-cancelling timeout race abandons requests.
Full guarded scope execution uses its ORIGINAL store, pointer/search transactions
and source byte/event/staged-read budgets. The discovery timer cannot cancel it,
so a legitimate large history is not repeatedly timed out into a dead letter.
A long full-repair scope can occupy this repair worker; independently reserved
fresh execution capacity is a separate unqualified prerequisite, not a claim
made by this unit. Bookkeeping SQL uses transaction-local 5-second
statement and 1-second lock limits. A per-backend/prefix session advisory lease
allows one bounded repair owner at a time and is released before returning;
the worker's existing four-connection pool leaves three connections for work.
Do not run a legacy consumer against the same backend during this opt-in.

## Durable handoff and retry policy

The scheduler reuses the existing owner-provisioned service tables. Candidate
metadata lives in `search_consumer_pending` under an internal backend ID with
prefix `__ar_bounded_candidates_v1:`. It is not an admitted session, real retry,
canonical record or readiness result. The real backend's retries, attempts,
backoff and dead-letter state remain separate. Internal IDs hash the selected
backend/prefix; bounded progress also binds the lookback window. Backend names
starting with `__ar_bounded_` are reserved and refused by the opt-in, and backend
and prefix inputs are size bounded. No schema, role grant or IAM change is added.

Every page's candidate handoff and fixed prefix/window cursor commit in one
transaction. A crash before commit repeats the page; a crash after commit leaves
durable candidates and resumes the cursor. Known-pointer traversal includes live
and tombstoned keys, with its own durable keyset cursor, and keeps cycling even
while a saturated object listing is unfinished. Object discovery likewise keeps
cycling while a large known-pointer traversal is unfinished. Traversals preserve the
original start watermark and margin so a long scan does not lose changes behind
its cursor when it exceeds the lookback window. Discovery high-water advances
only after both traversals finish; it does not assert readable index coverage.

Retry and discovery work receive alternating first turns. Same-revision hints
do not reset a candidate's deferral. Selected keys are HEAD-checked before a new
revision can revive a dead letter; reordered listing hints alone cannot do so.
Real retry scoring, caps and backoff remain unchanged. Outcomes are persisted
before candidate acknowledgement. Candidate acknowledgement compares its
captured revision and update time. Real retry acknowledgement and outcome writes
compare the complete captured row, so a concurrent newer retry cannot be removed
or overwritten, even when update timestamps have equal millisecond precision.
An outcome that observed an existing retry uses a conditional update, so a
newer successful deletion cannot be undone by a delayed failed or busy outcome.
An outcome that observed absence may insert a first retry, with conflict-do-nothing
preserving a concurrently inserted row.

An unavailable HEAD never revives a dead letter. Alive keys still use the real
consumer and its ordinary failure accounting. A failed bookkeeping transaction
leaves candidates unacknowledged and the cursor unchanged where appropriate;
the existing consecutive-failure health policy still applies.

## Fresh discovery is a separate prerequisite

This unit qualifies bounded known-session and repair progress only. All new
listing candidates have unknown native creation provenance. A new session at
the tail of a saturated lexicographic listing is discovered only when traversal
reaches it. Upload time and database insertion time are not native creation time.
No thirty-second availability or sixty-second summary claim follows from this
flag or its controlled tests.

A future producer candidate index must establish independently bounded
discoverability and bind the actual receipt commit, attempt/incarnation,
tenant/privacy epoch and every manifest/sibling snapshot through apply. Candidate
existence must never become commit authority. This change neither reads that
future index nor repairs the unmanaged mutable-manifest commit/snapshot gap.

## Validation and rollback

PGlite tests exercise atomic handoff crash points, long fixed-window traversals,
duplicate/reordered pages, unchanged retry deadlines, dead-letter revision gates,
old-completion races, retry/discovery fairness and positive known-key progress.
A guarded pipeline test reads actual synthetic canonical objects, retains both
partial sibling retries, later completes both search rows, and erases their known
scope after the manifests disappear. Existing tenant, sibling/alias and erase
regressions remain required. These tests use no live service or model.

Turn the flag off to return to the unchanged legacy progress namespace. Internal
candidate/progress rows remain available for a later opt-in; do not delete real
backend retry rows as cleanup. Re-enable only with the same qualified bindings.
