# Bounded incomplete workspace search

`READ_API_SEARCH_PARTIAL_SESSIONS=skip-bounded` is an explicit self-host SERVICE
mode. Unset, empty and `refuse` retain their existing refusal behavior; legacy
`skip` retains its documented behavior, including its unbounded answer. The
hosted Lambda refuses both skip modes before opening a connection. A portable
adapter must declare `exclude_session`, as for legacy skip. No mode is activated
by this source change, and older services images refuse the new enum value.

Every workspace search page, including cursor pages, first obtains the entire
bounded partial-session set for the verified workspace. Up to1000 IDs can be
excluded using the existing adapter predicate before LIMIT/keyset pagination.
Overflow, an undecided enumeration or a failed check returns 503
`backend_unavailable` before querying without exclusions. It does not return an
empty successful page or the legacy `session_partial_unbounded` 200 answer.

After the ordinary query and its existing tenant, filter, ordering and erasure
checks, the mode checks the same workspace's bounded metadata again. Overflow,
failure or a newly partial ID that was not already excluded refuses the whole
page with 503, returning no event rows. A session that became complete can remain
excluded for that request; start a new search to include rows preceding a cursor.
Each check retains the existing deadline. No new role, grant, source authority,
database column or query implementation is introduced.

A successful page with excluded sessions contains only:

```json
{"incomplete":{"reason":"session_partial"}}
```

It also has `X-Sessions-Read-Incomplete: session_partial`. The new mode never
publishes the metadata IDs or their count in the response. The existing internal
excluded-session count remains telemetry only. If no partials were found, there
is no incomplete marker. Errors carry neither the success marker nor rows.
Session-scoped partial reads retain their existing refusal/retry policy.

These two checks bound the request's observed exclusion set; they are not an
atomic snapshot across Postgres metadata and an external search index. An
invalidation followed by repair between observations (ABA), or a change after
the final check, can remain unobserved. No per-hit source epoch, canonical
manifest commit or cross-store generation proof is asserted. A version-fenced
per-hit design is separate work. This mode does not repair excluded sessions,
make a search complete or qualify any latency target.

Control and MCP clients must preserve the typed reason, and a UI must distinguish
incomplete results from a complete no-match answer. Qualify those consumers
before activation. A positive partial-count snapshot below the cap does not
guarantee the set will stay bounded. Keep ordinary image/cohort, chart, review,
full CI and deployment gates; never inject an unsupported value through a raw
environment override or weaken privacy/liveness/erasure guards.

The regression fixtures use a real portable index and its Postgres metadata
predicate: old complete state with a new directory epoch, same-workspace
attribution, cursor invalidation, the 1000/1001 boundary, changes/failures between
query and response, and an adapter that ignores exclusions. Existing legacy
skip overflow tests remain required and unchanged.
