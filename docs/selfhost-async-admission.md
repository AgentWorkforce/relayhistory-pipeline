# Self-host async upload admission (`SELFHOST_INGEST_ADMISSION`)

Status (2026-11-08): code and tests only, default off (`sync`). Nothing is deployed, and no chart,
stack, migration, workflow or `generation()` change comes with it. This is the self-host counterpart
of the hosted design, [`docs/design/s3-first-async-ingest.md`](design/s3-first-async-ingest.md). Read
that first: this page only lists what is different.

The hosted Cloudflare stack input `sessionIngest.asyncAdmission` now defaults to `"on"` for a buffered
stage (2026-11-09). That changes nothing here: `SELFHOST_INGEST_ADMISSION` is separate deployment
config and still defaults to `sync`, and the hosted Worker's runtime default for an absent
`INGEST_ASYNC_ADMISSION` stays `off`.

Code:
- `src/session-ingest/selfhost-config.ts`: `SELFHOST_INGEST_ADMISSION` and its knobs.
- `src/session-ingest/selfhost-server.ts`: wiring, the startup gate, `/readyz`.
- `src/session-ingest/selfhost-admission.ts`: the consumer (scan, scheduler, dead letters).
- `src/shared/locker.ts` `assertConditionalWrites`: the conditional-write probe.
- `src/session-ingest/app.ts`: the `asyncAdmission.selfhost` hooks (inert unless set; the hosted
  Worker never sets them).

Tests:
- `src/session-ingest/__tests__/selfhost-admission.pglite.test.ts`: over real node:http, every
  migration in PGlite, a counted SQL runner and a scratch object store.
- `src/session-ingest/__tests__/selfhost-admission.test.ts`: settings, the probe against a fake S3
  endpoint that honours or ignores the conditions, the GCS create header, dead-letter keys, and the
  hosted import boundary.

## What it does

| Mode | Request path | Consumer |
| --- | --- | --- |
| `sync` (default; unset or empty is the same) | today's synchronous canonical path, byte for byte. No consumer, no probe, no inbox. | none |
| `async` | relaycontrol introspection, the privacy-journal witness (one store GET), parse, prepare and re-scrub, then ONE create-only inbox PUT. Answers the hosted queued receipt: the same receipt body and `x-relay-admission: {"version":1,"state":"queued"}`. | admits the inbox |
| `drain` | `sync` again | keeps admitting what is already in the inbox |

The mode is deployment config only. No request header or body can select it. The wrapper strips
`x-relay-ingest-identity`, and the opt-in is stamped on the identity relaycontrol verified.

**No SQL on the request path, and no fallback.** In `async`, the upload routes make no database call.
A witness failure, an inbox PUT failure or anything else that keeps a batch off the queued path is a
503 `delivery_unavailable` with nothing acknowledged, never a synchronous retry. Validation answers
(400, 403, 413, 415, 422) keep their synchronous status, code and body (tested side by side).

**The remaining authorization dependency.** The no-SQL claim covers the ingest database only. Every
request still makes one relaycontrol introspection call, with no positive cache by default, exactly as in `sync`
(`selfhost-auth.ts`). A revoked token or a removed `rth:sync` is refused on the next
request. `RELAYHISTORY_SELFHOST_INTROSPECT_POSITIVE_TTL_MS` (default off, at most 60 s) opts into a bounded positive cache in every
mode; the revocation lag is then that TTL (`docs/local-stack.md`, "Cache and revocation lag"). If relaycontrol is down, uploads get a retryable 503 `relaycontrol_unavailable` in every
mode.

**Status read.** In `async` and `drain` only, `GET /v1/delivery/admission?originId=…&receiptId=rhr_…`
(`rth:sync`, tenant from the verified identity, store reads only) answers
`{receiptId, state: admitted | refused | pending, code?}`, as hosted. In `sync` it stays 501.

## The consumer: the inbox is the queue

There is no queue self-host. The consumer runs in the same Node process, and every replica runs one.

- **Discovery.** A ListBucket scan of `<keyRoot>/.admission-inbox/` every `SELFHOST_ADMISSION_SCAN_MS`
  (default 15 s) finds every inbox object that still holds content (`pendingAdmissions`, the hosted
  recovery scan, with no age threshold). The request path also hands its fresh key to its own
  process's consumer, so an upload starts at once. That hint is a latency optimisation only: the scan
  is the authority.
- **Admission.** Each object goes through the hosted `admitMessage` (`admission-consumer.ts`),
  unchanged: decode and key binding, claim, privacy gate, writes, commit, outcome marker, inbox
  tombstone. The ledger is canonical, as on the synchronous self-host path. Nothing is forked.
- **Exactly once, as hosted.** Idempotency is the claim's (batch id + digest): a Desktop retry is a
  second inbox object whose admission replays; two replicas racing on one object converge on one
  admission, as concurrent synchronous retries do today. A crash at any point leaves the content in
  place for the next scan. Before the commit the claim resumes; after the commit but before the
  outcome marker, the claim replays and the outcome is written (both tested across a process restart).
- **Bounded.** `SELFHOST_ADMISSION_CONCURRENCY` (default 4) objects in flight per process, oldest
  upload first. Each object backs off on its own: the hosted 15 s to 5 min by attempt, the slot's
  `Retry-After`, 15 s for a pending privacy control, 5 min for a malformed object. The tenant slots
  (`INGEST_MAX_PER_USER` / `_ORG`) still apply inside the claim on the SQL ledger. With
  `INGEST_LEDGER=s3` there is no limit unless `INGEST_S3_TENANT_LIMIT=on`. With it on, the consumer
  has its own per-replica, in-memory pool (`tenant-limiter.ts`): `INGEST_MAX_PER_USER` per user and
  `INGEST_ASYNC_MAX_PER_ORG` per org (default half of `SELFHOST_ADMISSION_CONCURRENCY`, at least 1).
  A refusal at the cap is a deferral that does not count toward the dead-letter attempts
  (`docs/selfhost-composition.md` section 5). So that a deferred attempt does not spend a slot and its
  S3 claim first, the consumer leaves an object due, without starting it, while its org or its user is
  already at the cap. It knows the user for every key this process wrote (the request path and upload
  promotion pass it in-process, never in the object or the key), so one user's uploads from many
  machines are counted together. A key it only found by a scan (written before a restart, or by
  another replica) is counted by its machine directory instead, which can only start more than the
  cap allows (the limiter then defers it), never fewer.
  - **Store failure diagnostics.** A `ledger_store_*` retry line carries `store_status` (the store's
    HTTP status) or, for a request that failed below HTTP, `store_cause`: one of `econnreset`,
    `etimedout`, `econnrefused`, `epipe`, `abort`, `timeout`, `dns`, `tls`, `socket` or `other`,
    classified from the error's code and name, never its message.
- **Waiting for fence authority (`SELFHOST_ADMISSION_AWAIT_AUTHORITY=on`, default off).** With
  `INGEST_LEDGER=s3`, a claim for an org that has no fence-authority marker yet (no per-org marker and no
  valid deployment-wide one) answers `ledger_fence_authority_missing`; while the deployment-wide stop is up
  it answers `ledger_fence_authority_stopped`. Off (the default), each is an ordinary retry that counts
  toward the dead-letter attempts, unchanged. On, each is a deferral, like the tenant-limit deferral: the
  attempt does not count, so the object is never dead-lettered for it. The org's other entries wait
  `AUTHORITY_WAIT_MS` (60 s) without starting. After the window, one probe claim per org runs (the others
  wait for its answer), so a waiting org costs about one claim per minute per replica however large its
  backlog, and never delays another org. Two limits: the first pass, before the first answer, can start up to
  `SELFHOST_ADMISSION_CONCURRENCY` of its entries (each fails fast, none counted); and when a probe answers a
  code that is not an authority code (a transient ledger error, a claim lock wait, the tenant limit), no window
  is set, so on the next pump up to that many of its siblings may start, as for any other org. Use it while an org's desktops already upload direct and its
  marker is still being prepared (wave rollouts: the stop, the backfill, then the marker). A waiting org
  shows as `backlog` / `oldestAgeMs` in the status line and as `outcome=deferred` lines with the code,
  never as dead letters. Dead letters written before the flag was turned on stay parked until they
  expire or the operator deletes their markers.
  - **Not a deferral:** `ledger_fence_authority_invalid` and `ledger_fence_authority_org_mismatch`. An
    invalid per-org marker is the documented way to stop ONE org (`docs/selfhost-composition.md`,
    "Stopping admission"), and an invalid or mismatched marker is an operator error that must surface.
    Both stay ordinary retries and dead-letter after `SELFHOST_ADMISSION_MAX_ATTEMPTS`. To pause one org
    without dead letters, remove its marker instead (with no valid deployment-wide marker), or raise the
    deployment-wide stop.
- **One user, many machines (`SELFHOST_ADMISSION_LEARN_USERS=on`, default off; needs the tenant limit,
  `INGEST_S3_TENANT_LIMIT`).**
  - **The gap.** The tenant-cap hint skips, without a claim, an entry whose user is already at
    `INGEST_MAX_PER_USER`. It knows a key's user only from the in-process writer hint (request path and
    promotion). A key found by a scan (the backlog written before a restart, or by another replica) is counted
    by its machine directory instead. A user with N machine directories can therefore start up to
    N x `INGEST_MAX_PER_USER` admissions, and the limiter defers the excess only after each one's claim and
    inbox read. Measured on one replica: 1,259 deferrals in 10 minutes for one hot user, about 7 s of
    admission slot each.
  - **With the flag.** The consumer learns each machine directory's user from the tenant its first admission
    decodes. A machine directory (`…/m=srv_<hash of workspace, origin, user>`) belongs to exactly one user,
    so the mapping is exact. From then on, every key of that directory counts, and waits after a deferral, in
    the user's group, which is the group the writer hint uses and the limiter counts. Admissions of the
    directory already in flight move to the user's group when it is learned.
  - **Limits.** The map is in-process and holds at most 100,000 directories, first learned first out (FIFO,
    not LRU; no setting). An evicted directory falls back to its directory group until it is learned again.
    The first admission of each directory can still be deferred, as before.
  - **Guarantees.** The limiter after the claim stays the authoritative guard. The hint never starts more than
    the limiter allows. Because it counts this process's in-flight starts, an entry may wait slightly longer
    than the limiter alone would make it.
  - **Needs the tenant limit.** With `INGEST_S3_TENANT_LIMIT` off, startup refuses
    `SELFHOST_ADMISSION_LEARN_USERS=on` rather than start and do nothing.
- **One attempt of a batch at a time (`SELFHOST_ADMISSION_ONE_PER_RECEIPT=on`, default off).** Every attempt
  of one batch (the original upload and every desktop re-send) has its own key in the same receipt directory,
  `…/r=<receipt>/a=<time>-<nonce>`; the receipt is content-addressed by the batch digest. With the S3 ledger, a
  claim of a same-digest batch that is still pending resumes it with a new claim token. Two attempts of one
  batch in flight at once therefore make the second take over: the first writes its canonical objects and then
  loses its commit (`ledger_attempt_superseded`), with all of its work wasted. Measured on one replica at
  concurrency 8: 249 of about 1,000 admissions in 16 minutes, with 47% of the work being re-sends. With the flag,
  the pump never starts a key while another key of its receipt directory is in flight. The sibling waits,
  without a deferral or a claim, and once the first commits it is a cheap replay. The check runs before any
  tenant count or authority probe is taken, and the ending admission re-pumps. Across replicas, attempts can
  still race, as before. `SELFHOST_ADMISSION_SPREAD` only orders each replica's work differently, so replicas
  usually start on different machine directories; it is a preference, not exclusive ownership.
  - **Known limit, bounded.** No timeout wraps an admission, so an attempt that hangs would hold its batch's
    siblings. A sibling therefore waits at most 10 minutes after the in-flight attempt started
    (`ONE_PER_RECEIPT_MAX_WAIT_MS`). Past that it starts as it would without the flag, and supersedes the hung
    attempt as today. The operator sees the batch's backlog entry age past 10 minutes, then a
    `ledger_attempt_superseded` retry for the hung attempt if it ever ends, with the same `receipt_tag` as
    the sibling that committed.
- **One admission per session manifest at a time (`SELFHOST_ADMISSION_SERIALIZE_SESSIONS=on`, default off).**
  Different batches of one session write the same live-session manifest (writer.ts `resolveLocation`: the pointer
  `live-sessions/v1/ws=…/m=…/h=<source>/s=<session>.json` of the batch's machine directory). Started together,
  they race on its compare-and-swap. The loser re-reads, re-seals its chunk and backs off. Once the writer's
  attempts run out, it fails as `manifest_contended`, and the whole admission retries. With the flag, the pump never starts a
  key while another key in flight in this process may write one of its manifests. Unrelated keys still fill the
  free slots.
  - **Identity.** A key's conflict tokens are the first 16 hex of sha256 of the layout path components
    `h=<source>/s=<session>` of each record group (`writer.ts manifestConflictTokens`, the same grouping as
    `groupRecords`). Records with no session (`session_id` null or empty) are the origin's one `_none/_origin`
    group. Ids that `layoutComponent` maps to one path share a token. The writer then refuses the second id as
    `manifest_identity_mismatch`, as it does without the flag. Tokens are compared only within the key's machine
    directory (`…/m=<id>`, the manifest pointer's own (org, workspace, machine)), so another directory never waits.
  - **Missing metadata.** The request path hands the tokens to the consumer with its notify hint. A key found
    only by a scan (written before a restart, or by another replica), a malformed or foreign-org hint, or a batch
    of more than 64 sessions is a wildcard: it conflicts with every key of its machine directory. No scan decodes
    or GETs an inbox object for this. Once an admission decodes its batch, its hold narrows to its real tokens and
    waiting keys may start. A later notify also fills in an unknown key's tokens before it starts. A restart's
    backlog therefore runs one key at a time per machine directory until each is decoded; other directories run
    in parallel.
  - **No starvation, no waiting in a slot.** A blocked key never occupies a slot or takes a tenant count: the
    check runs after `ONE_PER_RECEIPT` and before the tenant cap hint. Within one pump pass, an older blocked key
    reserves its sessions, so younger keys that overlap it wait behind it. Without that, a steady stream of
    single-session keys could keep an older multi-session key waiting forever. Every end (admitted, retry,
    deferral, dead letter, failure, stop) drops the hold in `finally` and re-pumps.
  - **Bounded.** A holder blocks for at most 10 minutes after it started (`ONE_PER_RECEIPT_MAX_WAIT_MS`). Past
    that, the waiting key starts as it would without the flag.
  - **Scope.** The guard is per process. Across replicas, and for log-mode materializer writes, the manifest CAS
    and the ledger claims remain the correctness guard, as before. The erase guard (`withSessionWrites`) is
    unchanged.
  - **Counters.** The scan line adds `admission_overlap_waiting` (keys that are blocked now),
    `admission_overlap_waited` (starts since the last line that had waited) and `admission_overlap_unknown`
    (backlog keys whose sessions are unknown). These are aggregate counts only, never a key, token or id.
  Every admission log line carries `receipt_tag` and `attempt_tag`, whatever the flag: the first 8 hex of a
  sha256 of the receipt directory and of the inbox key. Attempts of one batch share a `receipt_tag`, so a
  sample can show which supersedes came from a sibling attempt. Neither tag is the key.
- **Several replicas (`SELFHOST_ADMISSION_SPREAD=on`, default off).** Every replica lists the same inbox.
  With strict oldest-first (off, unchanged) they all start on the same oldest entries, and the losers end as
  `already_terminal` / tombstoned or `retry ledger_attempt_superseded`: measured with 2 replicas, about half of
  each pod's claims were wasted, claim time tripled, and 2 replicas admitted no more than 1. With spread on,
  each process draws a random salt at startup and orders its due work in two tiers:
  1. entries older than `SELFHOST_ADMISSION_SPREAD_GRACE_MS` (default max(120000, 4 x
     `SELFHOST_ADMISSION_SCAN_MS`)): oldest first, exactly as off;
  2. the rest: by sha256(salt, machine directory), oldest first within it. The machine directory
     (`…/m=srv_<hash of workspace, origin, user>`) holds all batches of one user's machine, so they stay
     together on whichever replica reaches them first, and two replicas start on different machines. A hot
     user with several machines spreads by machine (order across a user's machines is not required).
  The promotion pass does the same with `SELFHOST_UPLOAD_SCAN_BATCH`: objects past the grace are chosen
  fairly across origins, oldest first (as off); the rest fill the batch a whole `o=` origin at a time, in
  salted order (round-robin across young origins would hand every replica the same first object of each).
  No replica index, StatefulSet ordinal, lease or heartbeat, and no extra request: it works on a Deployment
  with random pod names and any replica count, during a roll included. It is an efficiency hint only: every
  replica still lists and may admit every entry, duplicates stay safe through the claim's idempotency and the
  ledger CAS, and the grace bounds what spread can delay. An entry no replica reached within the grace (a dead
  pod, a roll, a replica-count change, a hot machine with a long run) is then taken oldest-first by every
  replica, as with spread off; nothing can be owned by nobody. Limits: within one hot machine directory the
  order is still oldest first, so a single machine's backlog is admitted by one replica at a time only until
  it passes the grace; when the whole backlog is older than the grace, every replica works tier 1 and they
  contend as before (strictly no worse than off). Set the grace above the normal backlog age and below the
  admission latency you can accept for the unluckiest machine. The tenant-cap hint, authority waits and
  backoff apply unchanged on top of this order.
- **Dead letters.** After `SELFHOST_ADMISSION_MAX_ATTEMPTS` failures (default 20, the hosted queue's
  max retries) in one process, the consumer writes a marker at
  `<keyRoot>/.admission-dlq/<the inbox path>.json` holding `{v, kind, code, attempts, atMs}`. It holds
  no content and no tenant field beyond what the path already names. Every replica skips the object
  while the marker is live.
  - **14-day retention.** A marker is live for 14 days (1 209 600 s, the hosted DLQ's message
    retention), measured from its last write. After that it has expired, and the object is attempted
    again from attempt 1, so it dead-letters again if the cause remains. Hosted, an expired DLQ message
    is gone and only the operator's recovery scan re-sends it. Self-host re-attempts on its own, which
    is never less safe: a re-attempt re-runs every check, so a redrive after a reset still refuses a
    pre-reset upload.
  - **Operator redrive.** Delete the marker. The next scan picks the object up.
  - **The bytes are never deleted.** No code path and no lifecycle rule here expires or deletes an
    acknowledged inbox object. Only a terminal outcome retires its content, with the hosted tombstone.
    A versioned bucket's noncurrent rule then purges the old version; an unversioned MinIO bucket
    overwrites it.

## Privacy and deletion fences

Everything the synchronous claim enforces, the consumer enforces through the same SQL: the deletion
filter, the reset count, the owner, the commit-time invalidation and stale revisions. On top of that,
the hosted privacy-journal gate runs between the claim and any write (`assertNoLaterPrivacyControl`).

| A control lands after the upload, before admission | Result | Test |
| --- | --- | --- |
| disable | the claim filters the session: acknowledged, nothing stored (as a synchronous upload after the disable) | yes |
| reset, journaled | refused `delivery_privacy_superseded`; an upload after the reset is admitted | yes |
| re-enable after a disable, journaled | refused `delivery_privacy_superseded` | yes |
| any journaled control still pending | retried in 15 s, never admitted across it | yes |

**The journal invariant.** The journal only works if every reset and re-enable brackets it
(`beginPrivacyControl`, SQL, `settlePrivacyControl`). Self-host serves no selection or reset route
today (501), so the invariant holds trivially. The app's own control routes, if they were routed, are
refused before SQL in this mode (a non-ordered control is a 503; tested). Two operational rules
follow:

1. **No out-of-band reset or re-enable while the inbox is non-empty.** A reset applied straight in SQL
   (an operator, a script) bypasses the journal. An upload still in the inbox would then be admitted as
   post-reset content. Either bracket it with the journal or first move to `drain` and wait for
   backlog 0 and no dead letters.
2. **Roll back as `async`, then `drain`, then `sync`.** Wait for backlog 0 (`/readyz`) between `drain`
   and `sync`. In `sync` nothing admits the inbox, so objects left there wait, unadmitted but never
   lost, until the mode is `async` or `drain` again.

A future self-host selection/reset route must journal its resets and re-enables, the way the hosted
`journaled()` does. A disable needs no journal. Open PR #392 adds a disable-only self-host selection
(re-enable is a 400). Under it, the consumer's later claim filters the session, and an admission that
claimed before the disable has its commit invalidated, then retries into the filter.

## Conditional writes (startup gate)

The inbox needs a real create-only PUT, and the journal needs a real compare-and-swap. Both adapters
already send them:

| Backend | Create | Compare-and-swap |
| --- | --- | --- |
| S3, MinIO | `If-None-Match: *` (412 or 409 refused) | `If-Match: <etag>` |
| GCS | `x-goog-if-generation-match: 0` | `x-goog-if-generation-match: <generation>` |

A backend that silently ignores them (an old MinIO, an S3 look-alike, a proxy that strips the header)
would turn a create into an overwrite. So in `async` and `drain`, startup runs
`assertConditionalWrites` once, at `<keyRoot>/.admission-probe/v1/ws=probe/m=srv_<nonce>/probe.json`:
create, refused re-create, swap, refused stale swap, read back, then a best-effort delete. Any
failure refuses startup with `ConditionalWriteUnsupported` (`create_only`, `compare_and_swap` or
`probe_failed`), naming the property and an error code only. `sync` never runs it. If the credential
cannot delete, one small probe object per pod start remains.

## Readiness and telemetry

- Probes (internal only, never routed publicly). The exact contract is in
  `docs/selfhost-composition.md` section 5.
  - Both `/healthz` and `/readyz` pin the effective mode, `admission: "sync" | "async" | "drain"`.
    In `async` and `drain` they add
    `consumer: {ok, state, backlog, oldestAgeMs, deadLettered, inFlight, lastScanAgeMs}`, which holds
    numbers and a closed `state` (`starting`, `ok`, `stale`, `stopped`) only.
  - `/readyz` in `async` is 200 only while the consumer's last scan succeeded within
    max(3 × scan interval, 60 s), or the upload-promotion pass that scan started is still making
    progress (a listed page or a finished promotion) within that window. A long pass is work, not a
    hang; a pass with no progress for the window still reads `stale`. `lastScanAgeMs` keeps its
    meaning (the age of the last successful admission scan), so it can exceed the window while the
    consumer is `ok`. The database is deliberately not part of it: a database outage shows as backlog,
    and uploads keep succeeding.
  - `/readyz` in `drain` needs the consumer AND the database (`SELECT 1`), since the request path is
    synchronous again.
  - In `sync`, `/readyz` is unchanged apart from the added `admission: "sync"`.
- Logs:
  - one `ingest.admission` line per attempt, with the hosted fields (`outcome`, `error_code`, `stage`,
    `offset` = lag ms, `attempt`, `db_error_*`), plus `outcome: dead_lettered`; an admitted or refused
    one also carries its wall time per phase: `admission_read_ms`, `admission_claim_ms`,
    `admission_gate_ms`, `admission_objects_ms`, `admission_commit_ms`, `admission_finish_ms` (bounded
    integers, `ADMISSION_PHASE_FIELDS` in `shared/log.ts`); every one carries `receipt_tag` and
    `attempt_tag` (8 hex of sha256 of the receipt directory and of the inbox key; correlation only, never the
    key; see "One attempt of a batch at a time");
  - `ingest.admission_lock_alert` for 55P03 / 57014;
  - one `ingest.admission_consumer` line per scan: `admission_backlog`, `admission_oldest_age_ms`,
    `admission_dead_letters`, `admission_in_flight` (bounded integers in `shared/log.ts`), or
    `outcome: scan_failed`.
  - Never a key, body, token or header value (tested).

## Object-store permissions

The exact per-prefix contract (operations, the startup probe and its cleanup, S3 and GCS notes) is in
`docs/selfhost-composition.md` section 5.

## Reads right after an async upload

`async` answers 200 once the upload is in the inbox. The manifest gains the new chunks when the
consumer admits it, but the session pointer row (`sessions.session_index`) only moves on the
consumer's next reconcile. Between the two, the manifest is at revision N+k while the pointer still
names revision N, and the read API's canonical routes (`/timing`, `/turns`, `/metadata`, `/catalog`,
message ids) refuse the session with 501 `unsupported_by_backend` and a `*_manifest_mismatch` reason.
The refusal is correct: the pointer and the manifest disagree.

`READ_API_CANONICAL_PIN_LAGGING_POINTER=true` on the self-host read API serves the indexed
generation instead: the first chunks of the current manifest whose content hash chain equals the
pointer's digest, at the pointer's revision. It pins only when the manifest revision is newer than
the pointer's, the pointer digest is an exact prefix of the chain, and the pinned manifest passes
the same validation as a stored one. Every other pointer check (user, session, machine, workspace,
harness) is unchanged, so a rewritten chunk, a revision regression, another user or an erased
session is still refused. The newer chunks appear after the next reconcile.

The flag is self-host only (the hosted Lambda never reads it), exactly `true` enables it and
anything else is off, and the code default is off. `e2e/selfhost/compose.yaml` sets it.

## Env

| Variable | Values | Default |
| --- | --- | --- |
| `SELFHOST_INGEST_ADMISSION` | `sync`, `async`, `drain`; anything else refuses startup | `sync` |
| `SELFHOST_ADMISSION_CONCURRENCY` | 1..32 | 4 |
| `SELFHOST_ADMISSION_SCAN_MS` | 1000..600000 | 15000 |
| `SELFHOST_ADMISSION_MAX_ATTEMPTS` | 1..100 | 20 |
| `SELFHOST_ADMISSION_AWAIT_AUTHORITY` (`async`/`drain` with `INGEST_LEDGER=s3`; a silent no-op with `sql`, which never answers these codes) | `on`, `off`; anything else refuses startup | off |
| `SELFHOST_ADMISSION_SPREAD` (`async`/`drain` only; set with `sync`: refused) | `on`, `off`; anything else refuses startup | off |
| `SELFHOST_ADMISSION_SPREAD_GRACE_MS` (`SELFHOST_ADMISSION_SPREAD=on` only; set otherwise: refused) | 1000..86400000 | max(120000, 4 x `SELFHOST_ADMISSION_SCAN_MS`) |
| `SELFHOST_ADMISSION_ONE_PER_RECEIPT` (`async`/`drain` only; set with `sync`: refused) | `on`, `off`; anything else refuses startup | off |
| `SELFHOST_ADMISSION_SERIALIZE_SESSIONS` (`async`/`drain` only; set with `sync`: refused) | `on`, `off`; anything else refuses startup | off |
| `SELFHOST_ADMISSION_LEARN_USERS` (`async`/`drain` only; set with `sync`: refused; acts only with the tenant limit) | `on`, `off`; anything else refuses startup | off |
| `SELFHOST_UPLOAD_SCAN_BATCH` (`HISTORY_UPLOAD_DIRECT` allowlist/on) | 1..2000: upload-inbox objects promoted per scan, fair across uploading origins (`o=`), oldest first | 256 |
| `SELFHOST_UPLOAD_PROMOTE_CONCURRENCY` (`HISTORY_UPLOAD_DIRECT` allowlist/on) | 1..64: promotions in flight at once within a scan | 8 |
| `READ_API_CANONICAL_PIN_LAGGING_POINTER` (read API, not ingest) | exactly `true`, anything else is off | off |

To restore the pre-2026-11-15 promotion shape (serial, 16 per scan), set `SELFHOST_UPLOAD_PROMOTE_CONCURRENCY=1` and `SELFHOST_UPLOAD_SCAN_BATCH=16`. The expiry rule (judged at the PUT time) has no switch: judging it at promotion time deleted valid uploads.

The knobs are read only in `async` and `drain`. No new secret, role, grant, migration or bucket
setting is needed. The Locker credential must be able to put, get and list under `<keyRoot>/`,
including the dot-prefixed `.admission-inbox`, `.admission-dlq` and `.admission-probe` roots, which
are disjoint from every tenant prefix.

## Known limits (follow-ups)

- **Scan cost grows with history.** Tombstones and outcome markers stay, as hosted, so each scan lists
  every past upload's two small objects. At 15 s that is fine for a kind or small self-host. A large
  one wants a lifecycle rule that expires only small objects under `.admission-inbox/` (never pending
  content, which is always at least 256 bytes), or a consumer that deletes the tombstone after the
  outcome.
- **Attempt counts are per process.** A restart starts an object again from attempt 1, and N replicas
  each spend their own budget before the shared marker stops them all.
- **Desktop.** No change. It treats the 200 as delivered. Polling the status route for refusals is the
  same follow-up as hosted.
