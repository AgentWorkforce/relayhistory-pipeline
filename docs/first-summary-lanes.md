# Reserved capacity for native first summaries

The default `SESSION_BRIEF_FIRST_SUMMARY_LANE=all` preserves the existing
single-worker scheduler. This feature adds no schema, permissions, model
provider or publication path.

For a native canonical installation processing historical backfill, run two
separate `SERVICE=session-brief` worker deployments using the same qualified
image, canonical bindings, explicit workspace list and existing service account:

| Setting | First-summary worker | Backfill worker |
| --- | --- | --- |
| `SESSION_BRIEF_FIRST_SUMMARY_LANE` | `fresh` | `backfill` |
| `SESSION_BRIEF_FIRST_SUMMARY_WINDOW_SECONDS` | `120` | `120` |
| `SESSION_BRIEF_SWEEP_SECONDS` | `5` | `5` |
| `SESSION_BRIEF_ENABLED` | `true` | `true` |
| `SESSION_BRIEF_CANONICAL_INPUT` | `true` | `true` |

Both workers retain the existing credential, model, quota, lease and workspace
settings. Non-default lanes require canonical input. The fresh worker requires
a positive sweep interval and claims at most **one** session per tick regardless
of `SESSION_BRIEF_BATCH`. Its outer worker loop awaits that call; it starts no
detached work. Each fresh replica therefore reserves one model-call slot. Size
replicas for concurrent fresh arrivals and provision the backfill deployment
independently; a serial batch of five is not five concurrent model slots.

Deploy the pair with identical windows. An `all` worker can claim fresh work
into its historical batch, defeating the reservation. A backfill-only rollout
temporarily reserves eligible sessions until they age out. Rollback both workers
to `all` and remove the extra deployment to restore the original topology.

## Eligibility and scheduling

The fresh lane selects a live directory scope with no brief outcome, or an
empty outcome without generated text whose live pointer revisions changed,
and an unattempted, error-free wakeup, whose historical creation time falls within
the configured window (`1..3600` seconds; default `120`). Creation is
`session_directory.created_at`: the earliest historical
`session_index.created_at`, derived from the manifest's `session.started_at`.
Native publication derives that start from the existing session start or the
earliest event timestamp. It is not the database insertion time or the latest
activity/upload time. Native records with no usable event timestamp retain the
existing ingest fallback clock; this feature does not invent timestamp provenance.
Future-dated starts do not enter the fresh lane until the database clock reaches
them.

A dedicated bounded sweep discovers these scopes independently of historical
reconciliation. Its wakeups are due immediately. If an indexer already armed an
idle-debounced wakeup, only this never-attempted first summary can bypass idle.
An empty metadata-only revision spent no model admission: when pointer revisions
change, the fresh worker can discover the newly available input and skip that
empty attempt's throttle. Same-revision empty input stays suppressed. Model
attempts, other previous outcomes and parked quota refusals retain their
ordinary due times and recovery policy. An eligible session that ages out
is no longer reserved and becomes ordinary backfill work; its wakeup is retained.

The backfill deployment excludes only currently eligible fresh work. It can
continue making progress while the fresh deployment is busy. SQL `SKIP LOCKED`,
lease ownership and generation checks remain shared between the deployments.
The existing admission function still checks every actual model request. Its
documented concurrent-worker budget softness is unchanged; adding replicas adds
to that existing concurrency bound.

## What this proves

The focused PGlite test holds a historical model request open, then creates an
active fresh scope and verifies the other worker dispatches and records it in
less than five seconds without releasing historical work. It also verifies
historical timestamps, workspace isolation, first-attempt-only bypass, leases,
caps and rejection of a revision changed during the model request.
A second pressure regression records an empty metadata-only first revision,
suppresses that same revision, then generates from new usable input while
historical work stays blocked and the ordinary 120-second throttle is active.

This reserves dispatch capacity. It does not claim an end-to-end deadline from
configuration alone: upload/publication latency, simultaneous fresh arrivals,
canonical reads, model service latency and resource provisioning still matter.
The canonical revision/privacy guards remain authoritative. If revisions change
during every model request, stale output is refused; publishing a continuously
changing snapshot requires a separately reviewed coverage contract. Validate
real newly created provider sessions while backfill is running, timing from
actual creation and checking recorded native summary provenance.
