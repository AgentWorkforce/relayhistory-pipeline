# Operator erase runtime (source only, default off)

Khaliq ordered implementation of per-session operator hard-delete on 2026-11-11,
relayed by infra-chief. This supersedes the implementation hold for the per-session
contract, not the historical per-user reset proposal. Production deploys, migration
applications, credentials, IAM and flag activation still need his separate explicit OK.

Migration 050020 follows 050000/050010. It is inert until its narrow entry points are
called. The ingest role gets no direct runtime-table or search-table privileges.
Legacy erase/step helpers are owner-only from creation; the ingest login mutates
state only through admission/lease-gated runtime RPCs. A separate read-only, tenant-bound RPC exposes the permanent fence to the read API;
the consumer-only upsert installs canonical identity atomically with the fence check.
The usual ledger checks, sentinels, generated ACL and guarded rollback apply. A used
runtime cannot be rolled back: durable write obligations and receipts must survive.

The supported initial runtime is synchronous canonical self-host ingest with versioned
S3/Locker and Postgres or OpenSearch search. Direct desktop upload (`HISTORY_UPLOAD_DIRECT`), ordered, lazy, buffered, history-managed,
independently published analysis, active large reads and live brief-document pipelines
are refused before fencing until their writer-drain protocols exist. Source collisions
in older source-free analysis tables and ambiguous/lossy object identifiers also refuse.
No unsupported mode can report a completed hard-delete.

Before a writer starts any object I/O it registers a persistent obligation under the
same ordered advisory locks as erase admission. Only confirmed object writes and ledger
commit close it. An erase fence refuses subsequent registration and index upserts;
previous writers must finish before any deletion. There is deliberately no age-based
expiry. An interrupted or ambiguous write can block completion indefinitely. Recovery
must establish that the writer is stopped and reconcile its object writes before an
operator closes the obligation; this release does not automate that operator action.

Leased workers must reauthorize before external effects and every receipt update.
Metadata purge verifies absence and records counts atomically. Aliases remain in
content-free erase scope records after pointers are physically deleted. Relationships,
extensions, summaries, briefs, publications, facts, ownership and revision rows are
removed. Output facts use scope_source, not their event's source. Mixed digest cache
rows and an enabled independent digest writer refuse erase before fencing, preserving
other sessions' narratives. That pipeline needs its own generation-aware drain protocol.
Operational queue IDs, permanent fences and content-free audit receipts remain;
transcript payloads and object addresses are not retained there.


Causal coverage includes both actual PostgreSQL lock orders, durable writers, expired
leases, source/bucket/layout refusals, alias registration, role/tenant isolation,
physical purge, late metadata suppression, output-fact scope and digest isolation.
The composition below drives these primitives; the end-to-end proof covers its completed receipt and read behavior.

## Automatic self-host composition

The self-host ingest service binds the authenticated route to the durable SQL ledger.
With byte deletion enabled it scans the durable queue on startup and every second;
restarts resume outstanding receipts. A failed provider step returns a static retryable
failure receipt. Repeat Control DELETE to retry; GET only observes. A live writer keeps the receipt pending. Mixed staged payloads produce a bounded
`stagedObjects` failure with code `staged_objects_require_drain` on the first scan;
failed receipts are not polled again until a repeat DELETE. The worker never substitutes a timeout
for proof that a writer stopped, or a delete request for proof that all versions are gone.

All settings remain unset by default. Any deployment or activation below needs Khaliq's
separate approval; these are configuration requirements, not instructions to execute now.

| Setting | Requirement |
| --- | --- |
| SESSION_ERASE_FENCE_ENFORCED=1 | Consistent on every ingest, pipeline consumer and service read API replica before enabling the operator API. Ingest refuses async or drain admission and direct upload unless SESSION_ERASE_STAGES=scoped. |
| SESSION_ERASE_API_ENABLED=1 | Requires enforcement and a dedicated SESSION_ERASE_API_SECRET (32+ non-whitespace characters). Control uses its existing sessionErasureApi URL/secret settings; internal ingress stays private. |
| SESSION_ERASE_OWNER_API_ENABLED=1 | Optional, default off, read only while SESSION_ERASE_API_ENABLED=1. Adds the owner route (`<erase path>/owners/{callerUserId}`) and makes `GET /internal/v1/session-erase/capabilities` able to answer `session_delete_own: true`. Needs migration 20261211001000 applied; without it the capability is false and an owner request is 503. Same secret and ingress as the operator route. See [operator-session-erase-contract.md](operator-session-erase-contract.md) section 11. |
| SESSION_ERASE_BYTES_ENABLED=1 | Automatic versioned byte and search deletion. API can remain off while enforcing existing fences. |
| SESSION_ERASE_STAGES=scoped | Default `global`. See "Direct-to-S3 path" below. Needs SESSION_ERASE_FENCE_ENFORCED=1, INGEST_LEDGER=s3, INGEST_S3_ERASE_FENCE=on and an S3 store; with bytes, SESSION_ERASE_WORKER_TRANSITION=1 and the inbox lifecycle rule. |
| SESSION_ERASE_S3_BUCKET / REGION / ENDPOINT / KEY_ROOT | Must exactly match LOCKER_BUCKET / REGION / ENDPOINT and INGEST_KEY_ROOT. Root defaults to 96bulls. Only S3-compatible versioned storage is supported. |
| SESSION_ERASE_S3_ACCESS_KEY_ID / SECRET_ACCESS_KEY | Dedicated eraser credentials injected from the secret system. Existing ListBucketVersions + DeleteObjectVersion permissions; no transcript GET/PUT. Writer credentials are never a fallback. With SESSION_ERASE_S3_AUTH=role (below) none is set, and setting one refuses startup (`s3_auth_ambiguous`). |
| SESSION_ERASE_S3_AUTH=role / SESSION_ERASE_AWS_ROLE_ARN | Optional (default `static`, the row above). On EKS Pod Identity, the dedicated eraser IAM role assumed through STS; its session signs every eraser S3 request (and OpenSearch with SESSION_ERASE_OPENSEARCH_AUTH=sigv4). The pod's own role (the writer) only calls STS. See "Eraser role on EKS Pod Identity". |
| SESSION_ERASE_SEARCH_POSTGRES_URL | Dedicated bulls96_session_erase_search login on the same host, port and database as ingest metadata. Explicit atomic source bootstrap supabase/bootstrap/session_erase_search_role.sql requires a direct superuser operator and grants DELETE plus key-column SELECT only under forced tenant RLS. LOGIN/password provisioning is separate. The RDS adapter in infra creates the identity without superuser privileges; the runtime permits only the search-schema owner’s ADMIN creator edge (PG16+: no INHERIT/SET), and no outgoing memberships. Use the matching reviewed infra update, not the direct-superuser bootstrap on RDS. |
| SEARCH_INDEX_BACKEND=opensearch | Uses existing SEARCH_INDEX_OPENSEARCH_URL and INDEX_PREFIX plus dedicated SESSION_ERASE_OPENSEARCH_USERNAME/PASSWORD. The existing synchronous adapter deletes and verifies tenant/source/session documents. Basic-auth self-host OpenSearch is supported; no writer credential fallback. With SESSION_ERASE_OPENSEARCH_AUTH=sigv4 (default `basic`) there is no username/password (setting one refuses, `opensearch_auth_ambiguous`): requests are SigV4-signed (service `es`, SEARCH_INDEX_OPENSEARCH_AWS_REGION) with the eraser role's session, for an Amazon OpenSearch domain with IAM fine-grained access control. |

### Eraser role on EKS Pod Identity

An AWS install whose pods authenticate through EKS Pod Identity, and whose OpenSearch domain
uses IAM fine-grained access control with no internal user database, has no static eraser key
and no basic-auth user to give the eraser. It opts in with:

| Setting | Value |
| --- | --- |
| SESSION_ERASE_S3_AUTH | `role` (unset or `static`: the static key, unchanged) |
| SESSION_ERASE_OPENSEARCH_AUTH | `sigv4` (unset or `basic`: the basic-auth user, unchanged); OpenSearch backend only |
| SESSION_ERASE_AWS_ROLE_ARN | the dedicated eraser role, `arn:<partition>:iam::<account>:role/[<path>/]<name>` |
| SEARCH_INDEX_OPENSEARCH_AWS_REGION | the domain's signing region (sigv4 only) |

The ingest pod's Pod Identity role is the writer. It never signs an eraser S3 or OpenSearch
request: its credentials (only the Pod Identity / container credentials endpoint, refused
unless it is the agent, ECS or loopback address) are used for two STS calls in
SESSION_ERASE_S3_REGION, GetCallerIdentity and AssumeRole of SESSION_ERASE_AWS_ROLE_ARN
(session `96bulls-session-erase`, 900 seconds, refreshed five minutes before expiry). The
eraser refuses when the pod already runs as the eraser role (`aws_role_is_ambient`: writer and
eraser would be one identity) and when STS returns a session of another role or account
(`aws_role_mismatch`). A failed assume is a retryable failed receipt, never a retry with the
writer's credentials, so "writer credentials are never a fallback" still holds. A role ARN that
neither store uses, role auth without one, or sigv4 on a non-OpenSearch backend refuses
startup. Each refresh is bounded: every ambient and STS request (body included) aborts after
10 seconds, and the whole refresh fails `aws_role_refresh_timeout` after 25 seconds (not cached;
the next request retries), before any store request is sent. The role is AWS-only: on
LOCKER_PROVIDER=azure, SESSION_ERASE_S3_AUTH and SESSION_ERASE_AWS_ROLE_ARN refuse startup as
`azure_s3_settings_conflict`, and SESSION_ERASE_OPENSEARCH_AUTH=sigv4 as
`aws_role_azure_unsupported` (Azure Blob with an IAM-only OpenSearch domain is not supported). Startup makes one non-blocking probe and logs
`{"event":"session_erase_aws_role","outcome":"assumed"|"failed","code":…}` (codes only), so
an STS outage never stops ingest. Only EKS Pod Identity is supported, as for the search
consumer's SigV4 (IRSA web identity is not).

The eraser role needs (the administrator creates it; nothing here does):

- a trust policy allowing the ingest Pod Identity role `sts:AssumeRole` (and `sts:TagSession`,
  since Pod Identity sessions carry session tags);
- S3: `s3:ListBucketVersions` on the bucket with `s3:prefix` `<keyRoot>/*`, and
  `s3:DeleteObjectVersion` on `<bucket>/<keyRoot>/*`. The verification listing needs nothing more;
- OpenSearch: `es:ESHttpPost` on `domain/<name>/<prefix>-*/_delete_by_query` only (the adapter
  sends only `POST <index>/_delete_by_query?refresh=true&conflicts=proceed`; the endpoint-scoped
  resource keeps the role from indexing or updating documents even without FGAC), and, with FGAC,
  a role mapped to only the role ARN with, on `<prefix>-*` only, `indices:data/write/delete/byquery`,
  `indices:data/write/bulk*`, `indices:data/write/delete`, `indices:data/read/search*`,
  `indices:data/read/scroll*` and `indices:admin/refresh*`, plus cluster
  `indices:data/write/bulk`. Delete-by-query runs its own scrolled search and bulk deletes under
  the caller's identity, so FGAC cannot grant it without search on the same indices; a basic-auth
  eraser user needs the same role. No index creation, mapping, write or cluster admin permission.

Search backend and index prefix must stay consistent across consumers/readers/eraser;
changing backend requires draining and erasing the old projection as a separate approved
operation. Database identity is pinned in the Postgres composition, and object-store
and search-target identity is persisted with the job so changed storage, backend or index
prefix cannot falsely complete an old job. Automatic deletion requires an ingest pool
of at least two connections: one holds the consumer search lock while another runs
lease and purge RPCs. Startup refuses a smaller pool.

The object eraser checks current pointers, historical dates, unindexed machines, upload
generations, every version and delete marker. IDs that cannot map unambiguously to their
stored layout are refused; a neighbor with a shared string prefix is never an erase target.
Mixed live-batch, buffered-batch, async inbox and direct-upload inbox prefixes are independently checked for
absence. Unknown sessions receive permanent fences and a verified zero-count receipt.

Search deletion holds the same metadata advisory locks as the pipeline consumer and
verifies the external projection before metadata purge. The optional Postgres search role
has no transcript-content SELECT, INSERT or UPDATE. Postgres projection state is purged
in the same scoped cleanup. Exact session read routes check the permanent fence both
before and after I/O; collection list/search endpoints return successful empty collections.

## Proof

CI runs src/session-erase/__tests__/operator-flow.minio.test.ts with the existing
FRONTIER_TEST_S3_* disposable loopback fixture. It applies actual upstream and HoopDb
migrations, uploads through real delivery, reads native directory/search/summary routes and summary/user aggregates,
erases all stores, verifies the completed receipt, checks 404 exact reads and missing raw
objects, preserves a neighboring object and suppresses same/new-origin re-upload.
Source projections are seeded as the consumer would; separate real PostgreSQL tests
prove consumer identity registration and both writer/fence lock orders.

For the optional actual Control HTTP proof, set OPERATOR_ERASE_CONTROL_CHECKOUT to an
installed relay-control source checkout when running that same test. The test imports
its existing PGlite/HTTP harness, creates only synthetic data, checks member refusal,
owner DELETE -> pipeline -> complete GET /erasure, exactly one completion audit and
unchanged memberships. This cross-repo proof passed locally at Control b503eaa; CI's
pipeline-only proof remains self-contained. No real database or store is used by either.

Per-user bulk hard-delete is not included. It requires a stable all-session inventory
across users/origins and bounded durable expansion into these per-session receipts.

A later canonical ID that encodes to an erased physical object prefix is permanently
refused with HTTP 409 `operator_session_erased` before object I/O. The object layout
cannot safely distinguish these identities. Reusing that prefix could let an old
worker delete the new session. This reservation persists with the erase fence.

Direct desktop upload must remain off on all writers; existing desktop upload grants
and outstanding witnesses require a separately approved revoke/drain protocol before
switching a previously direct-upload deployment to this initial erase runtime.

## Direct-to-S3 path (SESSION_ERASE_STAGES=scoped)

On the S3 upload ledger with async admission and direct desktop upload, the global staged-objects proof can never
pass. It needs `.admission-inbox/` and `.upload-inbox/` to be empty, but the S3 ledger, the privacy journal and the
upload fences live there, and queued payloads are normal. Processed payloads also leave their bytes behind as
noncurrent versions: async consumption overwrites an attempt with a small tombstone frame, and promotion deletes an
upload object.

With `SESSION_ERASE_STAGES=scoped`, a bucket lifecycle rule expires those processed copies, not the erase worker
(`src/session-erase/inbox-lifecycle.ts`).

**The rule.**
- NoncurrentVersionExpiration on exactly the two inbox prefixes, NoncurrentDays 1.
- It covers every path that stages a copy (late, refused, alias or direct uploads), with no listing.
- It never touches a current version: the ledger, journal, fences, outcomes and queued attempts stay.
- It does expire the *noncurrent history* of the content-free objects that share the admission-inbox prefix after
  a day. With the S3 ledger in the Locker bucket (no `INGEST_LEDGER_BUCKET`), these are all in each per-user
  admission directory `<keyRoot>/.admission-inbox/<org>/v1/ws=<ws>/m=srv_<32 hex>/` (async-admission.ts
  `admissionUserDir`):
  - the S3 ledger's `ledger/{batches,revisions,owners,rearm}/…` (ledger-store.ts `ledgerKeyMatcher`);
  - `privacy-journal.json` (`journalKey`) and `upload-fences.json`;
  - the uploads' status objects (`u=<sha256>.json`, upload-admission.ts).

  Also under the admission-inbox prefix, but in each origin's machine directory
  `…/ws=<ws>/m=<live machine id>/r=<64 hex>/`: the attempts' `outcome-*.json` (async-admission.ts `outcomeKey`).

  Nothing reads that history:
  - the object-store client never sends a version id (packages/object-store/src/s3.ts only reads
    `x-amz-version-id` from responses);
  - ledger compare-and-swap and every reader use the current object by key.

  It does remove rollback and forensic history under those prefixes. With `INGEST_LEDGER_BUCKET` the ledger lives
  in its own bucket, which the rule does not touch.
- Any other rule that expires anything under the key root must be **removed, not merged**. For example, the
  object-storage module's bucket-wide `expire-noncurrent-versions` (set `noncurrent_version_expiration_days = 0`).

**The check.** The eraser reads the configuration through its own lifecycle read (1 MiB cap, strict UTF-8) and the
same hardened parser the summary-sentinel preflight uses. The check passes only with exactly this scope:
- each inbox prefix has an Enabled rule whose plain prefix filter is exactly that prefix, with
  NoncurrentVersionExpiration NoncurrentDays 1, no NewerNoncurrentVersions and no `Expiration` (current versions or
  delete markers);
- no other enabled rule that can touch the key root expires anything, current or noncurrent. A tag-only or
  size-only filter counts as touching it. Rules elsewhere in the bucket, transitions and abort-multipart cleanups
  do not matter.

The sentinel preflight (`assertNoExpiryUnderRoot`) still refuses every expiring rule under the key root, except
exactly these two on a scoped install.

**When processed copies are gone.** About two days after each copy is *processed*, that is, after it becomes
noncurrent at consumption or promotion. This is not two days after the erase, and it is store-dependent:
- S3 rounds eligibility up to the next midnight UTC, then runs lifecycle asynchronously.
- S3-compatible stores (MinIO's scanner, Ceph RGW's lifecycle window) can take longer.
- The receipt does not carry this. The pass log line carries `staged_copies_expire_after_processing_hours: 48`.

**What the rule does not cover (residual).** A copy that stays *current* never expires under a noncurrent rule:
- an attempt queued at erase time that is dead-lettered (`admission_invalid`, or waiting on its marker);
- an upload never promoted (`history_upload_direct_excluded`, a missing witness key);
- uploads left in the prefix after direct upload is switched off.

The `erased_unverified` pass log line reports `dead_lettered_attempts_in_workspace`, an upper bound: the current
dead-letter markers (`<keyRoot>/.admission-dlq/<org>/v1/ws=<ws>/`) in the erased session's workspace (`unavailable` if the
listing failed). It is not attributed to the session, since that would mean reading payloads. Upload objects that
were never promoted are not counted (follow-up).

**Runbook, after an erase whose log line shows `dead_lettered_attempts_in_workspace` > 0:** list those markers,
redrive each attempt (the consumer refuses an erased session 409, and its copy becomes noncurrent and expires),
and delete manually any that fail again (`admission_invalid`).

This release does not erase them. To remove one, either:
- **redrive it:** the consumer refuses the session 409, and the copy becomes noncurrent and expires (not for a
  malformed `admission_invalid` attempt, which fails again on every redrive); or
- **delete it manually**, every version (the only remedy for `admission_invalid`).

The receipt stays `erased_unverified` (residual unverified).

**The pass.**
1. It requires a worker-transition install. A preexisting install refuses with `staged_scope_requires_transition`.
2. It checks the lifecycle configuration:
   - **`staged_lifecycle_missing`** (retryable): the configuration is readable but not exactly this scope. Apply
     the rule and remove other expiring rules under the key root, then repeat the DELETE.
   - **`staged_lifecycle_unreadable`** (retryable): the read failed (permission, timeout, a store error, a
     malformed document). Fix the read, not the rule.
3. It still proves the org-scoped `live-batches` and `buffered-batches` prefixes empty
   (`staged_objects_require_drain`), then erases as before.
4. **`stagedObjects` done, count 0** means: this pass deleted no staged copy, and it verified that the exact inbox
   rule is in force. It does not mean every staged copy is already gone (see above).
5. The outcome is `erased_unverified`.

**Sweeps.** Sweep passes re-check the rule. When it is not exactly in force or not readable, they log
`operator_session_erase_sweep` / `lifecycle_check` with the code, and continue the canonical sweep.

**The fence.**
- The writer drain is unchanged: the async consumer and upload promotion deliver through the same SQL write
  obligations and S3 tombstones as synchronous admission.
- Async accept also refuses an erased session 409 before staging it:
  - it uses the same session identity as delivery, with every record counted;
  - at most 64 tombstone reads are in flight.

**Startup.** Scoped is refused unless all of these hold:
- `SESSION_ERASE_BYTES_ENABLED=1`;
- `SESSION_ERASE_WORKER_TRANSITION=1`;
- `INGEST_LEDGER=s3`;
- `INGEST_S3_ERASE_FENCE=on`;
- an S3 store.

**Applying it.** `aws s3api put-bucket-lifecycle-configuration --bucket <bucket> --lifecycle-configuration
file://rule.json` replaces the whole configuration. Keep the rules that touch nothing under the key root, and
remove every other expiring rule under it:

```json
{"Rules": [
  {"ID": "erase-inbox-noncurrent", "Status": "Enabled", "Filter": {"Prefix": "<keyRoot>/.admission-inbox/"},
   "NoncurrentVersionExpiration": {"NoncurrentDays": 1}},
  {"ID": "erase-upload-inbox-noncurrent", "Status": "Enabled", "Filter": {"Prefix": "<keyRoot>/.upload-inbox/"},
   "NoncurrentVersionExpiration": {"NoncurrentDays": 1}}
]}
```

The eraser needs no new permission. The standard eraser policy's bucket statement (GetBucketVersioning,
GetLifecycleConfiguration, GetEncryptionConfiguration) already allows the read.

## Failed writes and operator recovery

Confirmed writes remove their obligations after all object work and ledger commit
succeed, so successful traffic does not accumulate rows. Exceptions persist `failed_at`
without releasing the obligation; even a lost-response write can still reach storage.
A crash can leave `failed_at` unset. Neither age nor a failure timestamp proves stopped.
The index `(org_id, workspace_id, writer_id)` supports exact writer recovery.

An operator can inspect outstanding work as the migration owner, scoped to the tenant:

```sql
SELECT writer_id, min(started_at) AS started_at, max(failed_at) AS failed_at, count(*) AS session_keys
FROM sessions.session_erasure_writes
WHERE org_id = $1 AND workspace_id = $2
GROUP BY writer_id ORDER BY min(started_at) LIMIT 100;
```

The executable parameterized statement is
`supabase/operations/operator_session_erase_recover_writer.sql`. Bind organization,
workspace, writer UUID and a boolean attesting that EVERY process for this writer
has stopped, all in-flight storage requests settled and its writes were reconciled.
The entire batch shares one writer UUID, so this proof covers every session in it.
Only then pass true for the fourth parameter. False/NULL releases nothing; another
tenant is untouched. Service roles cannot execute the statement because they lack
direct table privileges. Applying it to a real database still needs Khaliq's explicit OK.

Recovery removes only that writer's obligations and appends `writer_recovered` /
`writer_stopped_verified` audit events to affected erasure receipts. Repeating the
statement is harmless. It does not assert byte absence: the normal worker must still
verify/delete every object and search document before completing a receipt. Failed
or crashed obligations intentionally remain until this reconciliation; they are never
silently garbage-collected. SQL and privilege tests execute this exact statement.

Mixed staged namespaces contain payloads for multiple sessions. A leftover version or
delete marker therefore refuses completion instead of being deleted for one session.
The refusal is terminal for that attempt, not an endless in-progress loop. Drain the
upstream namespace under its separately approved protocol, then repeat Control DELETE.
The versioned MinIO proof covers an old upload payload plus a delete marker, explicit
failure/status, no byte deletion, no repeated scan, and successful retry after fixture drain.
