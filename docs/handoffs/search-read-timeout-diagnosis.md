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

The persistent credential-promise failure is **not the observed staging root
cause**. Read-only follow-up found a successful matching `/v1/events` search
in 807 ms on the same read API pod, with no restart. In six hours of that
pod's logs, one `/v1/events` request failed with a 503 after 3,301 ms. Three
fresh Pod Identity endpoint probes returned HTTP 200 in 0–1 ms; those probes
alone could not test an earlier in-process promise, but the same-pod success
does. The current evidence supports an intermittent deadline overrun, not a
permanently stuck refresh.

The failing phase remains unmeasured. The reader's two-connection Postgres
pool is also used by the session refresh route, which ran just before the
observed 503, but sequence alone does not prove contention. The portable
search path separately gives `state.partials` and `index.query` up to 3,000 ms
each. Its 503 log does not distinguish them. The available read-only database
role could not see `projection_state` rows or `pg_stat_activity` state and
wait fields. The next useful evidence is phase timing around one failure, or
the OpenSearch `_stats/search` query-count delta and a privileged read-only
`pg_stat_activity` sample during that request. An indexed, RLS-enabled
120,000-pointer PGlite fixture completed the partials check in about 0.1
seconds locally; this does not predict the staging RDS plan or load. Staging
had about 17,000 pointer rows in the affected workspace at the time of the
follow-up.

The deployed chart generation selects the v1
`<prefix>-transcript-events` index for both reader and writer by default.
Version 2 selects `<prefix>-transcript-events-v2` only when
`SEARCH_INDEX_OPENSEARCH_INDEX_VERSION=2` is set. The current staging chart
values set the same prefix and backend ID for both workloads and do not select
version 2, so an index or alias version mismatch is not supported by the
source configuration. The v2 analyzer grant is not part of this read path.

The credential deadline change is defensive hardening, not a demonstrated
repair for the intermittent staging 503. No chart timeout increase is
indicated without measuring the failing stage.
Raising `SEARCH_INDEX_OPENSEARCH_REQUEST_TIMEOUT_MS` alone cannot extend the
read API's 3,000 ms search deadline.
