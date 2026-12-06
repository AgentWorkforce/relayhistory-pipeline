# Self-host search read timeout diagnosis

The read API's `GET /v1/events?q=...` route checks the verified workspace, then
checks projection completeness before querying the portable search index.
`READ_API_SEARCH_PARTIAL_SESSIONS=skip` calls `state.partials` on **every**
workspace search page. The Postgres query joins live `sessions.session_index`
pointers to `search_index.projection_state` and
`sessions.session_directory`, compares the recorded epoch and coverage floor,
and returns up to 1,000 distinct canonical session IDs plus an overflow bit.
The index query then excludes those IDs. After OpenSearch returns, the reader
checks candidate sessions for erasure in Postgres. Coverage itself is a
constant `fromMs` check for this composition.

`SearchIndexError` with detail `timeout` is created by the read API's 3,000 ms
`deadline` around `state.partials` or `index.query`, or by the OpenSearch
client's own request deadline (10,000 ms by default). The 3,000 ms read API
deadline wins for search. The response maps any of these to HTTP 503
`backend_unavailable`; the log does not identify which stage timed out. A
Postgres statement timeout uses the reader pool's separate 2,000 ms limit and
normally surfaces as a PostgreSQL error, not `SearchIndexError timeout`.

The OpenSearch adapter signs each request with SigV4 credentials supplied by
the EKS Pod Identity endpoint. Credentials are cached until five minutes
before expiry, with concurrent refreshes coalesced. It uses the process's
global `fetch`, so it does not create a new client or connection pool per
search. Before this change, a
credential endpoint fetch had no deadline. If it never settled, the cached
in-flight refresh never cleared. Each subsequent search waited on the same
promise until the read API's 3,000 ms deadline, and no `_search` request reached
OpenSearch. The source fix bounds credential acquisition at 2,000 ms and
aborts its HTTP request, so a later search can retry a recovered endpoint.
The PGlite plus mocked OpenSearch regression reproduces a first stalled
refresh, a 503 with no `_search`, and a successful next search after the
credential endpoint recovers.

This mechanism explains a persistent read API timeout alongside a healthy
OpenSearch domain, but it is **not yet confirmed as the active staging fault**.
The read-only discriminator is to time the Pod Identity credentials endpoint
from the read API pod without recording its response, and to check whether a
failed `/v1/events` request reaches OpenSearch `_search`. If credentials are
fast, inspect `pg_stat_activity` and an `EXPLAIN (ANALYZE, BUFFERS)` of the
`postgresSearchState.partials` query for the affected tenant. An indexed
120,000-pointer PGlite fixture completed that check in about 0.1 seconds on
one local run; this does not predict the production RDS plan or load.

The deployed chart generation selects the v1
`<prefix>-transcript-events` index for both reader and writer by default.
Version 2 selects `<prefix>-transcript-events-v2` only when
`SEARCH_INDEX_OPENSEARCH_INDEX_VERSION=2` is set. The current staging chart
values set the same prefix and backend ID for both workloads and do not select
version 2, so an index or alias version mismatch is not supported by the
source configuration. The v2 analyzer grant is not part of this read path.

No chart timeout increase is indicated without measuring the failing stage.
Raising `SEARCH_INDEX_OPENSEARCH_REQUEST_TIMEOUT_MS` alone cannot extend the
read API's 3,000 ms search deadline.
