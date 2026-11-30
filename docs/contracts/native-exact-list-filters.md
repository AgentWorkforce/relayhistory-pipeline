# Native exact session-list filters

The Node read API (self-host service and Lambda) opts in with
`READ_API_SESSION_LIST_FILTERS=true` and migration
`20261105062400_session_directory_exact_filters.sql`. Unset, empty or `false`
preserves the existing route/dependency shape and named 501 responses for
`project`, `since` and `until`. Other flag values refuse startup. Applying
schema or enabling a deployment is a separate operator action, not this source
change. No Worker deployment profile or environment is modified.

`GET /v1/sessions` accepts these structured filters when opted in:

| Parameter | Meaning |
| --- | --- |
| `project` | Exact full `project_id`, case-sensitive with C collation; 1–255 characters. No basename, substring, case folding or subpath expansion. |
| `since` | Inclusive `last_activity_at >= since`. |
| `until` | Inclusive `last_activity_at <= until`. |

Dates use the existing date parser and are normalized to UTC. ISO timestamps
retain up to six fractional digits, matching PostgreSQL microseconds; greater
precision is refused. An upper bound is never approximated by adding a
millisecond to the exclusive `lastTsBefore` filter. Empty dates and reversed
bounds are 400. Each new parameter accepts one value only.

The new predicate is **ANDed** with all existing list/query filters, including
source, user, agent, readiness and the older first/last timestamp bounds.
Query `q` continues to require `READ_API_SESSION_QUERY=true`. Its project OR,
basename and label semantics remain unchanged inside its existing predicate;
they can never broaden a structured exact project predicate. For example,
`project=Example/Repo&q=project:Other/Repo project:Example/Repo` returns only
rows whose full ID is exactly `Example/Repo`.

The additive `sessions.query_session_directory_exact_for` RPC uses the existing
query validators, role/scope helper, pinned search path and read-only tenant
runner. It applies the project/date/readiness predicates before keyset ordering
and `LIMIT`, returning `limit + 1` rows for pagination. It grants only the
existing `bulls96_read_api` role EXECUTE; it changes no old function, table,
index, role or table grant. The function-boundary generator records that one
new RPC. Missing migration answers 501 `directory_not_migrated`, never an
unfiltered or fabricated empty successful page.

Filtered pages use the existing `b96q1:` cursor envelope with a fingerprint
containing all parsed q/list filters, exact project/date bounds, readiness,
and authenticated org/workspace/user. Changing or removing any bound filter,
or reusing the cursor in another tenant, is rejected. The old fingerprint and
SQL are unchanged when no new structured parameter is present.

Owner-buffered list union cannot prove these metadata predicates and refuses
with 501 `list_filters_with_buffered`; no buffered row or privacy/readiness
gate is silently skipped. The ordinary canonical list remains unchanged.

The real API → tenant runner → PGlite test exercises exact/near/subpath/case
IDs before LIMIT across multiple pages, full q/source/date combinations,
inclusive lower/upper microsecond bounds, cursor binding, tenant isolation,
missing migration, role ACLs and unchanged default refusals. Existing list
readiness goldens and query/list tests cover the legacy path.
