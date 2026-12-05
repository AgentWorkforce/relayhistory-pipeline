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

An in-place column addition to today's table is not enough: `generation` is absent from its
`ORDER BY`, so `FINAL` would collapse generations. The additive target must either be a sibling
canonical table whose `ORDER BY` includes the generation or a table replacement with an explicit
dual-read cutover. Buffered-origin rows keep their existing table/gate and are unioned only at the
read boundary; they must not be copied into an unpublished canonical generation.

## 5. Reader contract for option B

Generation isolation, not a marker precheck, is what prevents partial rows. The read changes still
must preserve today's fallback semantics:

- session first and continued pages resolve one scoped head by any physical/canonical alias;
- every page treats either legacy alias marker as owing during the compatibility period;
- a session cursor binds the committed generation. A moved head or newly owed scope returns the
  existing retry/restart class before a body is sent, rather than switching generations mid-page;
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

For workspace pagination, promotions between pages can change which complete generation is
searched, as live data changes today. That may require an ordinary restart/deduplication policy,
but every row returned is still from a sealed generation. A strict snapshot-across-pages promise
would require a workspace snapshot token and is intentionally not claimed here.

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
   table, retention/GC contract, and grants. Existing `transcript_events` remains for legacy and
   buffered rows during dual read.
3. **Reader placement.** Worker and Lambda query changes must land before writer activation. Both
   serving entries use `createReadApi`, so one reviewed query contract can cover them, but their
   deployments and flags remain separate.
4. **Wake/redrive placement.** One coalesced durable wake per run with stable retry identity. This
   fixes amplification; it does not by itself make a scope converge.

Safe ordering is additive schema -> dual-read readers (generation path dormant) -> resumable writer
dormant -> synthetic/shadow qualification -> separately approved activation. The writer refuses to
start unless registry, generation table, head table, and reader capability/version are all proven.

Rollback first disables new run creation. Existing runs are either drained to a sealed generation
or left invisible; they are never copied piecemeal into the legacy table. Readers remain dual-read
while any committed generation head exists. A down migration refuses while there is an open run,
an uncollected scratch generation, a committed generation not represented in the legacy projection,
or a retry/dead-letter promise. Returning to legacy-only reads requires a separately verified full
materialization of every committed head. Scratch cleanup is generation- and lease-scoped and never
deletes serving rows or bypasses erase retention.

The narrower alternative is acceptable only if the owner supplies a genuinely atomic per-scope
promotion primitive and proves all reader paths use it. Today's live table, marker checks, and
separate insert/delete operations do not provide one.
