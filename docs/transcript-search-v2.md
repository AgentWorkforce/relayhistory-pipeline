# Transcript search v2

The OpenSearch v2 index stores folded transcript text in native `wildcard`
fields. OpenSearch 2.15+ or Elasticsearch 7.9+ with the `wildcard` mapping is
required. An incompatible server fails bootstrap with `wildcard_field_version`
or `wildcard_field_mapping`. The index retains the original scrubbed content for
responses. Its analyzed content uses the standard tokenizer and lowercase
filter. Title, tool name, touched files and tags also participate in word search.

## Read API

`GET /v1/events?workspace=<workspace>&q=<text>` defaults to `mode=exact`. The
query is a literal case-insensitive substring of the content or task title.
OpenSearch v2 and PostgreSQL search the first 65,536 Unicode code points of each
event and the full task title. The event content returned by the API has its own
`maxContent` and page byte limits.

Native wildcard fields use n-gram candidates and verify the substring.
Frequent one- and two-character strings can still match many documents. Long folded literals use an exact phrase over overlapping positional trigrams
when a wildcard pattern would exceed Lucene's automaton budget. The trigram
fields include punctuation and whitespace and store only index postings.
Both paths run one query with the same tenant and session filters.

Add `mode=relevance` to request ranked results from OpenSearch v2 or PostgreSQL.
For example, `q=deployment+timeout&mode=relevance` searches words.
Percent-encode double quotes around a phrase to require adjacency. OpenSearch
uses fixed boosts for word and phrase matches in content and title. Changes
to other events do not move an unchanged hit across a cursor. PostgreSQL uses
`websearch_to_tsquery` with the `simple` dictionary and `ts_rank_cd` over a
weighted vector. Tokenization and scores are specific to each engine. PostgreSQL
also accepts its native web search operators.

Results sort by descending score, then the full event key in the requested
chronological direction. Workspace search uses the descending tie-break.
Continue with the returned opaque cursor and the same query, filters, backend and
coverage floor. Ranked cursors support the same response byte limit and liveness
checks as exact cursors. Restart pagination after an index cutover. Edits to
the event being ranked can change its match or position. With a nonzero
`READ_API_COMPLETE_SINCE`, a workspace relevance request must supply `since`
at or after that floor. The read API cannot merge relevance scores across
backends. ClickHouse and OpenSearch v1 reject relevance with `param_mode`.

## OpenSearch rollout and rollback

| Setting | Value |
| --- | --- |
| `SEARCH_INDEX_BACKEND` | `opensearch` |
| `SEARCH_INDEX_OPENSEARCH_INDEX_VERSION` | `1` by default. `2` selects `<prefix>-transcript-events-v2`. |
| `SEARCH_INDEX_OPENSEARCH_INDEX_PREFIX` | Existing shared deployment prefix, default `relayhistory`. |
| `SEARCH_INDEX_OPENSEARCH_NUMBER_OF_SHARDS` | V2 primary shards, default `3`. Set before bootstrap and keep the value for future bootstrap runs. |
| `SEARCH_INDEX_OPENSEARCH_ERASE_BOTH_VERSIONS` | Set `true` on v1 writers and the v1 operator eraser before v2 exists. A v2 writer or eraser already checks both indices. |
| `SEARCH_INDEX_OPENSEARCH_EXACT_TRIGRAMS` | Readers on v2: `true` answers exact q of 3+ code points from the trigram phrase fields instead of the wildcard fields (same matches, much cheaper over long ranges). Default `false`. |
| `SEARCH_INDEX_POSTGRES_BACKEND_ID` | Keep the same base value in the reader and each writer. V2 appends `.v2` to isolate its projection state, progress and retry records. |
| `READ_API_COMPLETE_SINCE` | Use the same supported history floor for each writer and its corresponding reader. |

V2 creates one replica per shard with a one-second refresh interval.
Existing URL, dialect, auth and TLS configuration applies. Grant the writer and
operator eraser scoped deletion access to both concrete names. The other
generation can return an index-not-found response during initialization and
retirement. Authorization and deletion failures still fail the erasure.

1. Advance HoopDb to the services image's migration generation through the
   existing schema rollout, including the transcript relevance migration
   below. The consumer checks this generation even when its transcript index
   is in OpenSearch. Deploy the upgraded writer and operator eraser in v1 mode
   with dual erasure enabled. Keep the reader serving v1.
2. Run the existing `session-pipeline-consumer-bootstrap` with the v2 settings
   and the same canonical object prefix. It creates the index and verifies its
   mapping, shard settings and literal trigram configuration. Then run a second
   `session-pipeline-consumer` with the v2 settings. Its normal stale-projection
   reconciliation finds live scopes missing v2 state, reads the canonical
   transcript, writes scrubbed rows and records completeness against the
   current source epoch. The v1 writer continues to keep its own index current.
   Staged reconciliation serializes the same logical scope across writers.
   A takeover for another physical index restarts its inventory scan.
   Use the existing pending, dead-letter, backlog and tombstone diagnostics to
   establish that backfill has caught up.
3. Verify v2 on a reader instance with v2 settings before changing client
   traffic. Check complete and partial workspaces, a match past character
   4,096, a no-match query, terms and phrases, multiple pages, exclusion and
   erasure. Measure cold and warm latency against the deployment's read
   deadline, including a common short term. Qualify v2 through the authenticated
   caller path before switching the active reader.
4. Switch the active reader to v2. Exact remains the default. Clients opt in
   to relevance per request. Keep the v1 writer running through the rollback
   window. To roll back, send traffic back to the current v1 reader and have
   clients restart pagination in exact mode.
5. After the rollback window, stop the v1 writer and ensure the operator eraser
   selects v2. Remove the retired v1 index using its exact concrete name after
   verifying that v2 is current and no service depends on v1. Keep deletion
   permission for the retired name so a dual erasure can distinguish the
   missing index from an authorization failure.

V2 bootstrap checks the analyzer settings and verifies token positions using
fixed synthetic text, by calling `POST /<prefix>-transcript-events-v2/_analyze`.
The principal that runs `ensureSchema` (the v2 bootstrap identity) needs the
index action `indices:admin/analyze` on `<prefix>-transcript-events-v2`:

- OpenSearch with fine-grained access control: add `indices:admin/analyze` to
  the bootstrap role's index permissions for the v2 index. The read, write and
  `_delete_by_query` permissions do not include it.
- Elasticsearch: the same action is granted by the `manage` index privilege on
  the v2 index, or by a role that names `indices:admin/analyze`.

The two failures need different remedies:

- A missing grant fails closed as non-retryable `unavailable` with bounded
  detail `http_403` or `http_403:security_exception`, after the index exists.
  Grant `indices:admin/analyze` and rerun bootstrap. Do not rebuild the index.
- `schema_mismatch` with detail `literal_trigram_analysis` means the stored
  analyzer settings or probed token positions are wrong. Rebuild a clean v2
  index from canonical data before cutover.

The [adapter configuration](search-and-runtime-adapters.md) describes the
other runtime settings and bounded backend errors.

## PostgreSQL rollout and rollback

Apply migration `20261204201052_transcript_search_relevance.sql` with the
HoopDb migrator before starting the new PostgreSQL reader or writer. The
migration adds the stored vector and its GIN index to an existing default
table. Plan for a table rewrite and index build on populated deployments.
On a fresh deployment the consumer bootstrap creates the table and indexes.
The bootstrap and migrator share an advisory lock, so either Job may start
first. If bootstrap created relevance objects before the migration ledger row,
the migrator adopts only the exact bootstrap definitions (functions, columns,
trigger and valid indexes) on a table that is as the bootstrap left it as a whole:
columns, constraints, indexes, triggers, policies, row security flags and rules.
It then applies and records the migration. Table grants and storage settings may
differ. An index an operator added to this table stops it too: drop it first and
add it again afterwards. To see the answer beforehand, run the read-only
`scripts/sql/transcript-relevance-check.sql` on the target database. Any drift
still stops with `unledgered_schema`; the migrate exit log names the first
bounded set of offending catalog objects for diagnosis.
For a custom search schema, run the owning adapter's explicit schema bootstrap.
Grant the custom writer role `EXECUTE` on that schema's
`transcript_search_vector_v1(text,text,text,text[],text[])` so PostgreSQL can
evaluate the generated column on writes. The standard migration and consumer
bootstrap grant this to `search_consumer_runtime`.

Existing rows already contain the original text. Keep the old reader serving
while upgrading the writer, then run `session-pipeline-consumer-bootstrap` once
for each workspace with existing events. Set `SEARCH_INDEX_BACKEND=postgres`,
`SEARCH_INDEX_POSTGRES_BACKFILL_FOLD_ORG_ID` and
`SEARCH_INDEX_POSTGRES_BACKFILL_FOLD_WORKSPACE_ID`. The job applies the same fold
as the writer to 32 existing rows per transaction with tenant settings bound.
It can be retried. The new reader returns a 503 on exact search if it finds an eligible pending
row. Its log records `folded_content_backfill_required`. The indexed readiness
check and search share a PostgreSQL snapshot. Cut over after the backfill has
finished for the served workspaces.

The new writer stores the full search fold. When an old writer changes
searchable content, a trigger invalidates any stale extended fold. The
generated vector is recomputed on writes and the legacy prefix is maintained
for rollback. The PostgreSQL query keeps forced row-level security.
Depending on the role and query plan, a query can scan its tenant's rows.

To roll back, restore the previous reader and writer binaries before applying
the matching guarded SQL in `supabase/rollbacks`. The rollback removes the
extended derived fields, indexes and functions and retains source text and the
legacy prefix.
