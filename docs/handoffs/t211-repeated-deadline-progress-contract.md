# T211 repeated-deadline progress contract

Status: source contract for review. This document and its synthetic RED fixture authorize no
production migration, query change, flag, dispatch, landing, or rollout.

Base: `7ee1261000f57d6d76b0644c30d184f5b1e44aa3`.

## 1. Reproducer fixed before design

The test-only commit `66693f7d86784a52b4f98b6cceb767dd30c79965` (tree
`97331f9a3ad5b7afc762ca392cd0f68a43fafc8a`) adds only
`src/session-pipeline/__tests__/search-index-stream-ch.test.ts`.

Run:

```sh
bun test -t 'repeated bounded hosted passes' src/session-pipeline/__tests__/search-index-stream-ch.test.ts
```

Expected RED on that commit: `expect(attempts.at(-1)?.complete).toBe(true)` receives `false`.
The data is generated locally by `generate(31)`; it contains no production identifiers or content.

Each of three fresh invocations uses the same scope and pointer revision, sequential object reads,
and a fresh deadline. Each completes three 31-chunk passes and reaches the same cutoff five chunks
into pass 4. The per-invocation meter is identical:

| attempt | complete | passes | chunks | events | bytes | inserted | deleted | needs_full |
|---:|:---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | false | 4 | 98 | 297 | 93,372 | 0 | 0 | 1 |
| 2 | false | 4 | 98 | 297 | 93,372 | 0 | 0 | 1 |
| 3 | false | 4 | 98 | 297 | 93,372 | 0 | 0 | 1 |

Every outcome is `scope_too_large,stream_deadline`. `transcript_events` is empty after each
attempt. No cursor, fold, or staged output survives the invocation, so a larger but still bounded
fresh invocation repeats rather than converges.

## 2. Where progress is lost

The hosted binding supplies ClickHouse plus the canonical stream, not the Postgres staged
reconciler (`src/session-pipeline/lambda.ts:555-583`). `streamedReconcile` calls
`streamCanonicalScope` anew on every invocation (`search-index.ts:1413-1425`). Its pass results,
the wanted map, directory fold, and pass cursor live only in the process. A deadline returns an
owing state (`search-index.ts:1427-1433`) and preserves no source cursor.

The existing staged reconciler does not solve this case as-is:

- hosted Lambda does not bind it;
- the current stage's own contract says passes 1-3 are not staged and a resumed attempt rereads
  them (`staged-reconcile.ts:33-36`);
- its migration and RPC grants are the self-host/runtime surface, not an approved hosted registry;
- pass 4 writes the serving index before final completion (`staged-reconcile.ts:18-27`), just as
  the hosted stream can retain pass-4 writes before a later deadline
  (`search-index.ts:1481-1497`).

Therefore a durable cursor alone is insufficient. The work before the cursor and the output being
built must both be restart-safe.

## 3. Serving-reader inventory

The Cloudflare Worker and hosted Lambda use the same `createReadApi` implementation. The Worker
binds its ClickHouse client at `packages/session-read-worker/src/index.ts:655-691`; the Lambda uses
the same app through `src/session-read-api/lambda.ts`.

| serving path | present completeness behavior | continuation behavior | sufficient for live incremental writes? |
|---|---|---|---|
| `GET /v1/sessions/:id/events` over `transcript_events` | `sessionGate` checks `needs_full` for the requested id only on the first page (`app.ts:888-905`, `1215-1223`) | an ordinary ClickHouse cursor sets `continuing=true`, so later pages do not check | no |
| `GET /v1/events?session=...`, exact mode | same `sessionGate` first-page check (`app.ts:1270-1275`) | exact cursor pages skip the check | no |
| `GET /v1/events?session=...`, relevance adapter mode | outer gate is rerun because only exact mode marks a cursor continuing | adapter output is still selected separately from its state read | not an atomic proof |
| `GET /v1/events?q=...`, workspace exact search, skip-partials off | partial sessions are checked on the first page (`app.ts:1316-1320`) | later exact pages do not recheck | no |
| workspace search, skip-partials on | recomputes partials and excludes listed ids on every page (`app.ts:1295-1315`) | an overflow can return `session_partial_unbounded` as an incomplete 200 without an exclusion set | no strict no-partial guarantee |
| ClickHouse candidate/newest page | candidate keys and newest rows are two independent queries (`page.ts:195-204`) | neither query carries a projection generation; a promotion or live write can occur between them | no |
| verified canonical-object replay for old sessions | checks the requested id before and after every object page (`app.ts:1147-1164`, `1191-1211`) | its object cursor is source-generation-bound | it does not read `transcript_events`; retain unchanged |
| owner-buffered event pages | serves the caller's gated buffered objects before canonical search when no canonical pointer is present | backend-transition cursor guard applies | separate source; retain unchanged |
| directory list readiness (`includeReadiness` / `readyOnly`) | reads the Postgres directory readiness row on each list query; incomplete search passes call `invalidateDirectoryEvents`, which clears readiness but retains old metadata (`session-directory-events.ts:576-588`) | each continued list page executes the readiness RPC again | fail-closed readiness, but not a transcript-row visibility fence |
| Output/digest facts | separate fact tables and state. ClickHouse readiness also detects canonical transcript sessions with no complete facts state (`clickhouse/output-query.ts:167-207`) | route reads happen after a separate readiness call | independent facts contract; hosted streamed search does not produce these facts |
| directory, timing, turns, titles, summaries, analysis, relayfacts | do not serve `transcript_events` | their own source/readiness contracts | out of this projection contract |

The legacy completeness table is also not a complete scope proof. It is keyed only by
`(org_id, session_id)` (`queries.ts:99-123`). The writer normally inserts the physical and
canonical ids in one batch (`search-index.ts:492-502`), but a reader asks only for the requested
id. It does not resolve and check both aliases. Workspace attribution additionally infers the
workspace from existing event rows or live pointers (`page.ts:286-348`). These markers remain
useful fail-closed signals, but they cannot be the atomic publication mechanism.

There is a second, independent visibility gap on a replicated ClickHouse deployment. Seeing a
committed head does not prove that the serving replica has every part of its generation. A lagging
replica can make the candidate query look legitimately empty, or can return a strict subset; the
newest query cannot distinguish either case after the fact. Checking a seal on another replica or
after candidate selection is too late. Worker and Lambda therefore need the same admission
primitive, executed against the exact serving replica before **every** candidate query, including a
query expected to return no rows.

## 4. Compared designs

### A. Resume chunks while writing the live table; use existing completion gates

This is the narrowest writer change: persist pass/chunk state, continue pass 4 into today's
`transcript_events`, leave both alias markers at `needs_full=1`, and clear them after the final
delete/directory step.

It is rejected as a correctness design:

1. cursor pages named above do not all recheck either marker;
2. a request can pass a marker check and then read live rows while the next batch is inserted;
3. candidate and newest are two queries without a common publication identity;
4. workspace overflow mode can explicitly answer without a complete exclusion set;
5. the current table's `ReplacingMergeTree` identity has no generation
   (`vendor/search-index/schema.ts:34-73`), so two complete projections cannot coexist under one
   logical key and be selected atomically;
6. inserts and deletes are separate operations. Clearing a marker after them cannot make the
   preceding sequence atomic, and clearing before them is worse.

A marker precheck around this design may reduce exposure, but does not prove that no partial output
was served.

### B. Durable source resume plus generation-isolated canonical output

This is the smallest design found that is demonstrably correct under bounded fresh invocations.
It needs an additive hosted run registry and an additive generation-aware canonical ClickHouse
projection; neither is implemented by this branch.

1. A run is keyed by the full physical scope plus canonical id and a source stamp:
   `(org, workspace, harness, physical_session, canonical_session, directory_epoch,
   admitted_manifest_fingerprint, reader_ruleset, retention_floor)`. The durable job/retry identity
   points to that run and never changes across attempts.
2. Each source batch commits its pass and manifest/chunk cursor with its deterministic fold output.
   A checkpoint and its scratch writes are one fenced registry transaction. Repeating a batch is an
   idempotent upsert under `(run, pass, manifest, chunk, logical_key)`.
3. Accumulators that grow with the session are rows, not one JSON blob. The reserved `fold` and
   `directory_seen` concepts in the existing stage are the shape to reuse, but all source passes
   must advance durably; rereading passes 1-3 cannot be called progress.
4. Canonical event rows are written incrementally to an isolated generation whose physical key
   includes `generation`. They are not selected by any serving query while the run is open.
5. Finalization reacquires the scope lock then canonical lock, rereads the source stamp and erase
   fence, and proves that every pass/chunk is sealed and the isolated generation equals an
   uninterrupted reference. A changed stamp abandons the generation and starts a new run. An erase
   publishes a higher-epoch tombstone and makes any late lower-epoch promotion lose.
6. Publication is one append to a per-scope canonical projection head. Readers select rows only for
   a committed head generation. The head is the visibility authority; legacy physical and
   canonical `needs_full` rows remain 1 until after this append, and are cleared afterwards. A
   crash in that gap is unavailable/stale, never partial, and retrying the same finalization clears
   them idempotently.
7. Old complete generations remain long enough to finish an in-flight request. A candidate query
   returns the generation with every key; the newest query uses that exact generation rather than
   rereading the current head. Missing generation rows abort the page rather than returning a
   subset.

#### Publication authority and serving-replica visibility

The additive registry assigns a monotonic `publication_seq` within each workspace. Every committed
head, erase tombstone, reset tombstone, and recreation is one ordered publication. The PG row is
the authority for the latest admitted sequence and scope incarnation; it is not itself evidence
that a ClickHouse replica can serve that sequence. Every reserved sequence becomes either a
committed operation or an explicit terminal no-op/abandon record, so a failed finalizer cannot
leave an unfillable hole in the ordered prefix.

Each ClickHouse replica independently certifies a contiguous workspace publication prefix. A
certificate is `(replica_id, workspace, publication_seq, reader_ruleset)` and is written only by a
replica-local verifier after it can read, with `FINAL`, all generation rows and chunk seals covered
by that prefix and reproduce their sealed counts and versioned digests. It cannot be copied from a
publisher acknowledgment. A hole, mismatched digest, unverified tombstone, or missing generation
stops the prefix. The certificate is monotonic for one replica incarnation; replacing/restoring a
replica creates a new `replica_id` and starts uncertified. The certificate lives in replica-local
state and is read through the same pinned route as the events; a distributed certificate table
would only move the visibility race.

The read binding must route the admission query, candidate query, and newest query to one named
replica for the request. If the infrastructure cannot prove that routing, generation reads remain
disabled. Pre-candidate admission succeeds only when the local certificate covers the PG
publication token; the certificate means its local verifier already reproduced all covered
generation counts/digests. After candidate selection and before newest, the reader also checks each
returned generation against its local seal. The candidate SQL is not run on admission failure.
This check is required even when the correct result is an empty page: only a covered publication
token can authorize an empty answer.

The PG publication catalog is multi-versioned by `publication_seq`. Head rows contain
`scope_incarnation`, `generation`, the final count/digest, and their source/erase epoch. ClickHouse
candidate selection takes the admitted sequence as an upper bound and returns that incarnation and
generation with every candidate. It does not resolve an unversioned latest head.

#### Read pins, draining, reset, and recreation

Before replica admission, a reader creates a bounded PG read pin on the chosen workspace
publication token and scope incarnation. A token pin protects all generations visible at that
snapshot. Candidate results add their exact generation set to the pin before the newest query, but
the broad publication-token protection remains through every continuation page. This is necessary
because a later candidate page at the same token can discover a generation absent from page one.
The newest query uses only the exact pinned `(scope_incarnation, generation)` pairs returned on its
page.

The pin lives across pagination. A canonical cursor carries an opaque pin id, publication token,
the scope-incarnation set (or its registry-bound digest), selected generation(s), query fingerprint,
and position. Each page renews the same bounded pin before reading; it never resolves the current
head again. The final page releases it, while a crashed client relies on its short expiry. GC first
marks a retained generation `draining`. From that point, a fresh first-page pin whose token could
select the generation is refused before candidate selection. A valid preexisting pin may renew and
continue, and its broad token also protects retained generations not encountered on its first page.
GC waits for every such pin to release or expire before deleting rows or seals. Candidate, newest,
and all continued pages therefore see one snapshot. Pin count, lifetime, generations per pin, and
renewals are capped; exceeding a cap fails before candidate selection.

Erase and reset are stronger than ordinary drain. Under the shared PG scope lock they increment a
monotonic `scope_incarnation`, publish a tombstone, revoke pins for the prior incarnation, and fence
its finalizers. Recreation uses another new incarnation; it never reuses the erased/reset one. A
run checkpoint, finalizer, head append, or retry CAS includes `(run_id, lease_nonce,
scope_incarnation, source_stamp)`. Late work can only touch an unselected old generation and cannot
publish. Readers choose the greatest incarnation/epoch, with a tombstone winning a tie.

Every page rechecks the authority incarnation/tombstone after its ClickHouse row selection. Before
any selected bytes enter a runtime or platform response buffer, it registers a transport operation
under the scope lock. That operation has exactly two authoritative terminal acknowledgments:

- `flushed`: the guarded transport irrevocably handed the complete response to the client before
  erase won the scope lock; or
- `cancelled`: the transport proves that every queued/runtime/platform copy was destroyed and that
  the operation can never resume or write another byte.

Erase/reset under the scope lock refuses new pins and transport operations, revokes idle pins,
signals cancellation to every open transport, and remains `pending` until each operation reports
one of those terminal acknowledgments. A deadline may request/escalate cancellation, but expiry is
not an acknowledgment and can never complete erase. A paused sender that wakes after cancellation
must consult the transport operation and fail before touching its former bytes. No lease timeout,
process death, or handler return is treated as proof that platform buffers are empty.

This is a capability boundary, not behavior the current Hono return path is assumed to provide.
Worker and Lambda generation reads stay disabled independently until their binding supplies a
reviewed transport guard with authoritative flush/cancel acknowledgment. If either platform cannot
supply one, erase remains pending for its unacknowledged operation and that generation-read path is
not enabled. Reset/recreation invalidates the cursor instead of mixing old and new output. Retention
is only a physical-lifetime promise; it never makes a stale cursor or finalizer valid.

An in-place column addition to today's table is not enough: `generation` is absent from its
`ORDER BY`, so `FINAL` would collapse generations. The additive target must either be a sibling
canonical table whose `ORDER BY` includes the generation or a table replacement with an explicit
dual-read cutover. Buffered-origin rows keep their existing table/gate and are unioned only at the
read boundary; they must not be copied into an unpublished canonical generation.

## 5. Reader contract for option B

Generation isolation, not a marker precheck, is what prevents partial rows. The read changes still
must preserve today's fallback semantics:

1. Both `packages/session-read-worker` and `src/session-read-api/lambda.ts` call the same
   `createReadApi` admission seam. The first page reads the authoritative PG publication token and
   scope incarnation, creates its read pin, selects a named ClickHouse replica, and verifies that
   replica's certificate and generation seals **before** candidate selection.
2. Candidate and newest run on that same replica and publication token. Candidate rows carry the
   pinned generation; newest consumes those exact pairs. If any selected row/generation is missing,
   the whole page fails. Deliberate byte/limit truncation remains allowed only after a complete
   candidate result has produced its cursor.
3. A continuation renews the cursor's pin and reuses its publication/generation set. It never
   performs an unpinned head lookup. Its broad publication token remains pinned across pages. Drain
   refuses fresh pins but allows an already valid continuation; erase/reset invalidates the pin and
   wins the post-selection/transport fence.

Failure is fail-closed and happens before a body is sent:

| condition | first page | continuation |
|---|---|---|
| authority, replica route, certificate, seal, count, or digest unavailable/mismatched | retryable `503 projection_replica_incomplete`; no candidate query | retryable `503` with the same cursor; no advancement |
| pin cap or registry unavailable | retryable `503 projection_pin_unavailable`; no candidate query | retryable `503`; no advancement |
| current snapshot intersects a draining generation | retryable `503 projection_generation_draining`; no fresh pin or candidate query | the existing valid pin may continue |
| pin expired without an epoch change | `503` on the first-page attempt | `409 cursor_projection_expired`; restart required |
| reset/recreation changed the incarnation | use the new admitted incarnation or retry | `409 cursor_projection_stale`; old rows are never returned |
| erase tombstone wins before the post-read fence | erased/not-found response with no event rows | erased/not-found response; privacy overrides the pin |
| candidate/newest loses a pinned generation despite a valid pin | retryable `503 projection_generation_missing`; record a contract violation | same; never return a subset |
| runtime lacks an authoritative flush/cancel transport guard | generation path disabled; do not acquire a pin | generation cursors are not issued on that binding |

An empty `200` is permitted only after successful admission at the requested publication token.
Neither a certificate miss nor a missing generation can degrade to an empty/subset success.

- session first and continued pages resolve one scoped head by any physical/canonical alias;
- every page treats either legacy alias marker as owing during the compatibility period;
- a session cursor binds the committed generation. An ordinary later head does not move the cursor;
  a newly owed, erased, or reset scope returns the retry/restart class before a body is sent rather
  than switching generations mid-page;
- workspace candidate queries join only committed heads and exclude/refuse every owing scope on
  every page. Strict mode refuses marker-scan overflow; it cannot claim exactness with an incomplete
  exclusion set;
- the newest-row query uses the candidate's generation. It never joins a newer head independently;
- erasure/liveness is checked after row selection as today. A head tombstone with the monotonic
  directory epoch is an additional fail-closed fence, not a replacement for the operator fence;
- directory `eventsReady` becomes true only after the head append. Its PG write can lag a committed
  generation safely; it must never lead it;
- Output/digest facts keep their separate state and do not become complete merely because the
  transcript head moved.

Workspace pagination is bound to the cursor's publication token. Promotions after that token do
not change its head set, and the broad pin prevents collection of any generation visible at the
token until the cursor finishes or expires. A new first-page request observes a newer token. Erase
and reset still preempt the old cursor through the incarnation/tombstone fence.

## 6. Required interleaving tests

The green synthetic fixture must use the same oversized generated scope as the RED test and compare
its final searchable rows byte-for-byte (after stable ordering) with an uninterrupted reference.
For each case it records attempts, per-attempt pass/chunk start and end, cut count, retry id,
scratch row counts, committed head generation, both legacy marker values, serving-row count, and
logical projection effects.

- repeated bounded fresh invocations advance committed cursors and finish; no open generation is
  served and both markers clear only after head publication;
- crash before checkpoint commit repeats one chunk with no duplicate logical effect;
- crash after checkpoint commit but before ACK resumes at the next cursor under the same retry id;
- crash after generation publication but before marker/directory cleanup is idempotent and causes
  one logical effect;
- duplicate delivery before, during, and after completion has one logical effect;
- revision/manifest-fingerprint change between attempts abandons old scratch; old progress cannot
  publish or mark the new revision complete;
- physical marker alone, canonical marker alone, and both markers owing all prevent successful
  acknowledgment/serving until recovery clears both;
- delete reconciliation is invisible until the new generation is complete; promotion exposes the
  reference set with all stale keys absent in one generation switch;
- erase before a run, during each pass, after scratch seal, and racing finalization publishes no
  stale generation; lower-epoch late work cannot beat the tombstone;
- cursor continuation during an open generation, after promotion, and after an owed transition
  never reads an open generation or mixes candidate/newest generations;
- existing per-body, aggregate byte, event, keyed-record, deadline, cancellation, and privacy
  limits remain enforced independently on every fresh attempt.

The source-contract fixture
`src/session-read-api/__tests__/generation-visibility-contract.test.ts` uses only synthetic logical
keys and runs the same model for Worker and Lambda. Before implementation it fixes these additional
interleavings:

```sh
bun test src/session-read-api/__tests__/generation-visibility-contract.test.ts
```

- a replica with no certificate cannot authorize an empty page, and a replica claiming the current
  sequence but holding only a subset fails its count/digest proof before the candidate query;
- a correctly certified empty generation returns an empty page, proving that emptiness is an
  admitted result rather than a lag heuristic;
- GC requested between candidate and newest and again on a continuation cannot collect the pinned
  generation. A fresh pin is refused after drain begins, while the already pinned continuation
  succeeds. The broad token also blocks collection of an older retained generation absent from the
  first page. Collection succeeds only after the terminal page releases the pin, and replaying the
  old cursor then fails;
- reset between pages invalidates the cursor and a finalizer from the prior incarnation. Recreation
  publishes a new incarnation, serves only its generation, and permits later collection of the old
  retained generation;
- erase between candidate and newest preempts the pin, prevents the newest read, and fences the
  old finalizer; erase after newest but before the response fence still returns no rows. Both
  orderings run for both runtimes;
- a Worker or Lambda sender pauses after selection for longer than its nominal deadline. Erase
  requests cancellation but remains pending after expiry; when the stale sender resumes it is
  refused, acknowledges cancellation, delivers zero keys, and only then lets erase complete.

These are lifecycle-model tests, not evidence that the current Worker, Lambda, PG registry, or
ClickHouse schema implements the contract.

The requested green success trace is therefore expected to show `attempts > 1`, `cuts > 0`, one
stable retry id, monotonically advancing pass/chunk cursors, final queue count 0, both marker values
0, scratch/run state sealed or collected, and exactly one committed projection effect.

## 7. Dependencies, migration boundary, and rollback

No implementation can be safely isolated to `search-index.ts` alone.

Required decisions owned outside this branch:

1. **PG/run registry placement.** An owner-reviewed hosted registry/RPC surface with a fenced lease,
   source stamp, per-pass/chunk checkpoints, bounded row staging, coalesced retry identity, and erase
   cleanup. The current self-host migration cannot simply be granted to the hosted service.
2. **ClickHouse schema placement.** A generation-aware canonical events table plus committed-head
   table, ordered publication log, replica-local visibility certificates, retention/GC contract,
   and grants. Existing `transcript_events` remains for legacy and buffered rows during dual read.
3. **Reader placement.** Worker and Lambda query changes must land before writer activation. Both
   serving entries use `createReadApi`, so one reviewed query contract can cover them, but their
   deployments and flags remain separate. The binding must expose a stable replica identity/routing
   primitive; without it, admission cannot compose with candidate/newest and the feature stays off.
4. **Wake/redrive placement.** One coalesced durable wake per run with stable retry identity. This
   fixes amplification; it does not by itself make a scope converge.
5. **Read-pin placement.** A bounded PG token/generation pin registry shared by Worker, Lambda, and
   GC, with renewal, expiry, drain, reset/erase preemption, observability, and abuse caps. A cursor
   pin is availability state; it is not transport acknowledgment and cannot complete erase.
   This is an additive T749 reader/GC dependency and does not revise the already reviewed T748
   writer-checkpoint decisions in item 1.
6. **Transport-guard placement.** Worker and Lambda need an independently reviewed boundary that
   owns all response bytes until authoritative flush or cancellation acknowledgment. An operation
   timeout only alerts/escalates. No generation-read flag may be enabled on a binding that cannot
   provide this guard; erase receipts stay pending rather than assuming cleanup.

Safe ordering is additive schema -> dual-read readers (generation path dormant) -> resumable writer
dormant -> synthetic/shadow qualification -> separately approved activation. The writer refuses to
start unless registry, generation table, head table, and reader capability/version are all proven.

Rollback first disables new run creation. Existing runs are either drained to a sealed generation
or left invisible; they are never copied piecemeal into the legacy table. Readers remain dual-read
while any committed generation head exists. A down migration refuses while there is an open run,
an uncollected scratch generation, a committed generation not represented in the legacy projection,
an active read pin, a draining retained generation, an uncertified publication prefix, or a
retry/dead-letter promise. Returning to legacy-only reads requires a separately verified full
materialization of every committed head. Scratch cleanup is generation- and lease-scoped and never
deletes serving rows or bypasses erase retention. Publication sequence and incarnation tombstones
are durable rollback data; neither is renumbered or dropped while any old cursor, generation, erase
receipt, or replica certificate may exist.

The narrower alternative is acceptable only if the owner supplies a genuinely atomic per-scope
promotion primitive and proves all reader paths use it. Today's live table, marker checks, and
separate insert/delete operations do not provide one.
