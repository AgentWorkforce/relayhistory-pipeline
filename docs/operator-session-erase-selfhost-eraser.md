# Operator session erase: self-host byte eraser

Lane C of the operator per-session hard delete. This is the piece that removes
a session's **bytes** from the self-host object store. The orchestrator (lane D)
decides when it runs and supplies its input. The SQL side (tombstones and
fences) is lane B.

- Library: `src/session-erase/selfhost-eraser.ts` (`eraseSessionBytes`, `planTargets`)
- Entry: `src/session-erase/selfhost-eraser-main.ts` (`runSessionEraseBytes`),
  dispatched as `SERVICE=session-erase-bytes` (a one-shot Job, see
  `docs/selfhost-composition.md`)
- Tests: `src/session-erase/__tests__/selfhost-eraser.test.ts`

The automatic orchestrator can use `eraseDiscoveredSessionBytes(eraser, key, options)`.
This scans strict version inventories for all machines and dates in the requested
workspace and the organization's upload generations, selecting only that exact
source and session. It finds uploads whose manifest event has not been indexed,
old date directories and publication generations without reading transcript
objects. The S3 role still needs only version listing and version deletion.

The caller must commit the session fence and drain outstanding writes first.
Discovery refuses identifiers changed by the legacy, lossy layout encoder
(`discovery_key_ambiguous`); it must never erase a neighbour that maps to the same
directory. An incomplete discovery or verification scan remains pending. Large
inventories use bounded continuations of the shared strict paged primitive,
including a fresh pass with deletion disabled to prove zero matching versions.
The existing location-based CLI remains available with its original scope and
staged-object age rules. Neither library entry enables itself; the automatic
caller must enforce `SESSION_ERASE_BYTES_ENABLED=1`.

Default off. `SESSION_ERASE_BYTES_ENABLED` must be exactly `1`. Unset, empty or
`0` returns `{"enabled":false}` before any config, credential or request is
read and before the store is touched. Any other value (including `true`) fails
closed with `session_erase_flag_invalid`. Nothing is deployed.

## Completion means bytes gone

A successful run reports `verified: true` only when a fresh, strict listing of
every target finds **zero versions and zero delete markers**. A traversal, a
checkpoint or a delete count is never proof. The orchestrator should mark an
erase complete only on `verified: true`. Anything else (a late write, staged
versions still inside the redrive window, a run budget exhausted) means "run
again later", not "done".

The SQL selection erase (`enabled:false` in `docs/selfhost-composition.md`
section 3) makes a session unreadable. It does not remove bytes. This eraser
does.

## What it deletes

Every version and every delete marker, by version id, of:

| Target | Key | Mode |
| --- | --- | --- |
| Transcript directory, per location and date | `{keyRoot}/{org}/v1/ws={ws}/m={machine}/h={harness}/d=yyyy/mm/dd/s={sid}/` (manifest, `raw/`, anything else under it) | prefix |
| "New sessions only" verdicts and held records, every user | `{keyRoot}/{org}/capture-policy-{verdict,hold}/v1/ws={ws}/u=<32 hex>/s=<sha256(source, sid)[:32]>/` (`src/session-ingest/capture-policy-layout.ts`) | listed under `…/ws={ws}/`, only this session's `s=` directory matched |
| Live location pointer, per location | `{keyRoot}/{org}/live-sessions/v1/ws={ws}/m={machine}/h={harness}/s={sid}.json` | exact key, erased **last** |
| Staged batch objects supplied by the caller | `{keyRoot}/{org}/live-batches/v1/ws={ws}/m=srv_…/b=….staged.ndjson.zst` | exact key |

`ws`, `harness` and `sid` are `layoutComponent` of the erase key's ids
(`src/shared/layout-component.ts`). Through `layoutComponent` two raw ids can
share one physical directory (for example `a:b` and `a_b` both map to `a_b`).
Erasing one of them erases that shared directory. This is inherent to the
storage layout.

Order: staged objects and transcript directories first, then the pointers, then
the verification listing. Keeping the pointer until last does **not** stop a
writer from re-creating bytes: a writer that finds its pointer writes into the
`d=` directory the pointer names. The benefit is where a re-creation lands. With
the pointer still present, it lands in a planned directory, so verify catches it
(`verified: false`) and a rerun erases it. Without the pointer, a writer would
create a fresh pointer and a directory at a new `d=` that may be outside the
plan. Pointers are erased only when every other target was fully traversed in
the same run **and** no staged version is still pending inside the redrive
window. Otherwise they stay for the rerun and are counted in
`deferredPointerTargets`.

It never deletes anything else:

- `planTargets` computes the allow-list from the request and refuses (with a
  code and no value) any location that is not this key's session, a
  `manifestKey` that is not that location's directory, a staged key that is not
  a `live-batches` staged object of one of the request's `srv_` machines, and
  any `buffered-batches` key.
- Before every delete, every doomed key is checked against the allow-list
  (`assertAllowed`): it must lie inside one of the planned transcript
  directories, or be one of the planned exact keys. This is in addition to the
  shared primitive's own per-page prefix check (`erasure_foreign_key`).
- Directory prefixes end in `/`, so `s=abc/` never matches `s=abcd/`, and
  exact-key mode never matches `s=abc.json.bak`.

## Inputs

```ts
eraseSessionBytes(eraser: PagedEraser, request: SessionEraseBytesRequest, options)

SessionEraseBytesRequest = {
  key: { orgId, workspaceId, source, sessionId },   // canonical (pre-encoding) ids;
                                                    // workspaceId as stored on publication rows
  locations: SessionEraseLocation[],                // 1..64, one per session_index row
  stagedKeys?: string[],                            // 0..1000, attributed by the caller
}
SessionEraseLocation = {                            // a session_index row's columns
  workspaceId, machineId, harness, sessionId,       // the row's values; each must equal
                                                    // layoutComponent of the key's id
  manifestKey?: string | null,                      // row.manifest_key: fixes d= (required
                                                    // unless the row has none)
  dates?: string[],                                 // yyyy-mm-dd, extra dates to cover
  storageProvider?: string | null,                  // row.storage_provider: s3 | r2 only
  bucket?: string | null,                           // row.bucket: must equal the eraser's
}
options = { keyRoot, bucket, dryRun?, concurrency? (1..16, default 4),
            maxRunsPerTarget? (default 50), stagedMinAgeMs? (default 48 h),
            authorize?, now?, log? }
```

Rows store the canonical workspace id (`tenant.workspaceId`). For a
layout-safe id (`[A-Za-z0-9._-]`, not starting with `.`) the canonical and
physical values are identical. Any other id does not match its layout-encoded
form and is refused (`location_not_this_session`), which fails closed.

**Lane D must have fenced the session (lane B) before it starts the Job.** The
process entry does not re-check lane B's tombstone or fence before each page
(`authorize` is not wired), so a write that is not fenced can land after the
verification listing.

Pass every `session_index` row of the session, for every machine and every
user, including tombstoned ones (`deleted_at` set), **except** rows in the
upload-generation layout (below). A row not passed is not erased. Each location
needs at least one date source. `manifestKey` is required unless the row has
none: it is the row's own key, and it binds the key root and org (a wrong
`SESSION_ERASE_KEY_ROOT` or org is refused as `manifest_key_mismatch`). A
location with only `dates` skips that cross-check, so a wrong key root, org or
date finds nothing and still reports `verified: true`.

**Publication-generation rows are excluded.** A `session_index` row written by
the self-host `session-publication` service has a `manifest_key` under the
upload-generation layout:
`{keyRoot}/{org}/upload-generations/g=<uuid>/v1/ws=…/m=…/h=…/d=…/s={sid}/publications/<uuid>/manifest.json`.
This eraser does not erase publication generations, which are a separate step.
Such a row is refused with `location_publication_generation`, and the whole
request is refused with it. Lane D must exclude these rows from this eraser's
request and track that session's publication-generation bytes as **not
erased**. The result's `verified: true` covers only the targets planned from
the request. It says nothing about rows that were not passed, and that includes
publication generations.

**Unbound publication generations are retained (relayhistory-pipeline#617).** A
retired generation created before 20261205174329, with no origin row, is erased by
no path: publication GC skips it, this eraser refuses its rows, and the in-service
worker and per-user erase refuse while its publication head exists. After a privacy
reset its reads are tombstoned, but its raw, manifest and derived versions under
`{keyRoot}/{org}/upload-generations/g=<uuid>/` may persist indefinitely. Record them
as **retained, not erased**. To list them, use the read-only report in
`src/session-ingest/publication-legacy-qualification.ts`: Azure generations from the
174328 to 174329 window can be `qualified` by their images' namespace digest; every
other one is unqualifiable. A `qualified` verdict deletes nothing. Design and source
check: [publication-gc-origin.md](design/publication-gc-origin.md#unbound-generations-unqualifiable-bytes-preserved-m1-relayhistory-pipeline617).

**Staged keys come from the orchestrator.** A staged key carries no session id.
Attributing a staged object to a session needs either the DB ledger or a read
of the object's header line (`groups: [source, sessionId][]`). The eraser key
holds no `GetObject` and the eraser does not read the DB, so lane D must
resolve and pass the list.

## Output

```ts
{ dryRun, transcriptObjects, pointerObjects, stagedObjects, versionsDeleted,
  stagedPendingVersions, incompleteTargets, deferredPointerTargets, verified }
```

Object counts are distinct keys, and `versionsDeleted` counts versions plus
delete markers. `deferredPointerTargets` counts the live pointers left in place
because a target was incomplete or a staged version is still pending. Any
deferred pointer makes `verified` false. In a dry run the same fields count
what would be deleted, `deferredPointerTargets` is 0, and `verified` is always
false. `verified: true` covers only the targets planned from this request (see
Inputs). The process entry prints this as one JSON line (`enabled: true`
added).

Exit codes (`exitCodeForResult` / `exitCodeForError` in the entry):

| Code | Meaning | Orchestrator action |
| --- | --- | --- |
| 0 | verified, disabled, or a dry run | done (verified only on `verified: true`) |
| 3 | ran to the end, not verified | rerun later |
| 2 | refused or misconfigured (`SessionEraseRefused`; stderr `error` is `session_erase_<code>`) | do not retry unchanged; fix the request or config |
| 4 | failed with any other error: S3 5xx or 403 (`s3_<status>`, e.g. object lock or legal hold), network, `erasure_*` inventory errors | the run may have deleted part of the session; rerun it |

Planning refusals happen before any listing or delete. The one refusal that can
follow deletes is the eraser's own guard (`key_outside_allowed_prefixes`),
which means a listing returned a key outside the plan. It needs a human, not a
blind retry.

## Verification

After the deletes, `verifyErased` runs on every target: a fresh, strict, full
listing from the start, which passes only when zero versions remain. Any
remaining version (a late write between delete and verify, a staged version
inside the redrive window), an exhausted verify budget, or a target whose
bounded runs ended early gives `verified: false`. The run is idempotent: a
second run deletes 0 and verifies true.

## The 48 h staged window

A staged object is the fan-out input of one upload batch, and **it can hold
many sessions' lines**. Until the fan-out has run, it is the only copy of the
other sessions' lines. The cloud eraser (`neon-s3-erasure/job.ts`,
`STAGED_ERASE_AFTER_MS`) therefore erases a staged object only once it is
older than the 48 h redrive window, and this eraser does the same. Versions
younger than `stagedMinAgeMs` (default 48 h, pinned to the cloud constant by a
test) are kept, counted in `stagedPendingVersions`, and make `verified` false.
Rerun after the window. Erasing a staged object erases the whole object,
including other sessions' lines, which by then have been fanned out into their
own directories.

`buffered-batches` objects are never deleted here. The buffered-GC redaction
protocol owns them (`docs/buffered-upload-gc.md`), and a direct delete would
break its barrier.

## Azure Blob (`LOCKER_PROVIDER=azure`)

The same three operator erase entries run on Azure Blob: this per-session Job (`SERVICE=session-erase-bytes`), the
per-user Job (`SERVICE=user-erase`, [operator-user-erase.md](operator-user-erase.md)) and the in-service erase worker
(`buildSelfhostEraseRuntime`). They erase through the strict Azure eraser (`src/migration/azure-blob-erasure/eraser.ts`),
and share one target, one preflight and one error classification (`src/session-erase/azure-target.ts`). With
`LOCKER_PROVIDER` unset or `s3`, nothing here applies and the S3 path is unchanged.

| Variable | Meaning |
| --- | --- |
| `SESSION_ERASE_AZURE_ACCOUNT`, `SESSION_ERASE_AZURE_CONTAINER`, optional `SESSION_ERASE_AZURE_ENDPOINT` | The erase target, through the same parser and rules as the session-analysis runner's `SESSION_ANALYSIS_AZURE_*` |
| `SESSION_ERASE_AZURE_ACCOUNT_KEY_FILE` | The Shared Key, from a mounted Secret file only. A plaintext `SESSION_ERASE_AZURE_ACCOUNT_KEY` refuses |
| `LOCKER_AZURE_ACCOUNT`, `LOCKER_BUCKET`, `LOCKER_ENDPOINT` | The writer's own settings. The target must equal them exactly: same account and container, and the same endpoint (both unset, or the same URL under the writer's rule: https, or http to loopback; no credentials, query or fragment). The Locker's key is never read |
| `INGEST_KEY_ROOT` | **Required in both Jobs**: the writer's pinned key root, set explicitly from the same chart value as the ingest service (`96bulls` by default). Every prefix is derived from it, so a different root would leave the real bytes untouched while empty prefixes verified. `SESSION_ERASE_KEY_ROOT`, when set, must equal it. The in-service worker uses its own ingest root |

Every `SESSION_ERASE_S3_*` setting must be unset on Azure.

**Preflight.** Before an execute run erases anything, the Job proves the account on the data plane. This is the
session-analysis runner's proof (`blob-versioning.ts`): blob versioning is on; the container and key are right; and
soft delete is either off or allows permanent delete. It writes and erases one probe blob under
`<root>/.runner-probe/session-erase/<uuid>/`, which is never a session key. Leftovers are cleaned only once they are
older than 15 minutes, so concurrent runs never touch each other's probe. The in-service worker runs the preflight
before its first byte work, never during ingest startup: a failing preflight leaves the erase retryable and erases
nothing, and ingest keeps serving. Each failing claim logs one line
(`operator_session_erase_preflight`, outcome `refused`, reason `<code>`), so expect one line **per claim** while the
account is broken. Two claims that start together before the first pass can both run the probe; that is harmless,
since each has its own directory and cleanup is age-gated. After a pass the result is cached for the process, and the
probe runs again after any Azure refusal.

**Dry run** (`SESSION_ERASE_DRY_RUN=1`, per-session Job only) lists and counts only. It runs no probe, so it reports
`"preflight":"skipped","executeRequiresPreflight":true`. A dry run never certifies that execute will pass. The
per-user Job has no dry run and refuses `dry_run_unsupported` on Azure.

**Refusals (exit 2).** Codes are bare; this Job prints them with its usual `session_erase_` prefix, and the per-user
Job prints them as they are.
- `azure_target_not_writer_store`, `azure_s3_settings_conflict`, `azure_writer_key_root_missing`,
  `azure_writer_key_root_invalid`, `azure_key_root_not_writer`, and the parser's `azure_account_*`, `azure_container_invalid`
  and `azure_endpoint_invalid`: checked before any request.
- `azure_blob_not_versioned`, `azure_blob_soft_delete_retained`, `azure_blob_permanent_delete_forbidden`,
  `azure_blob_auth_refused`, `azure_blob_container_missing`, `azure_blob_versioning_redirect`,
  `azure_blob_versioning_unverified`: from the preflight.
- Mid-run, by operation: a listing 404 (`azure_blob_container_missing`) or 403 (`azure_forbidden`), soft-delete
  retention, a forbidden permanent delete, or a redirect (`azure_redirect_refused`). A delete answered 404 means
  already gone and is not an error. A delete answered 403 stays a failure (exit 4, printed
  `erase_azure_delete_forbidden`): check whether the key was revoked or rotated.
- `store_not_azure` / `bucket_mismatch`: a `session_index` row must name `storage_provider = azure` and this container.
  A row that omits either is refused, because it could hold bytes elsewhere.
- A transient failure (5xx, network) exits 4: rerun.

**Soft-delete accounts.** With blob soft delete on and permanent delete allowed, the first execute run deletes every
version, and Azure keeps them as soft-deleted copies. The run therefore ends **not verified (exit 3)**. That is
expected, not a failure: the rerun deletes those copies permanently and verifies. Without permanent delete, the
preflight refuses (`azure_blob_soft_delete_retained`), because erasure could never complete.

**Receipts and endpoints.** The in-service worker's store identity (`storeRef`) hashes the account, container,
endpoint and key root. Two endpoints of the same account and container (Azurite's path style and the default host)
are therefore two identities, on purpose: a receipt never moves to another endpoint. Change the endpoint only with no
erase outstanding.

**Proof.** The fake-server tests cover every path: `selfhost-eraser-azure`, `user-erase-azure` and
`selfhost-runtime-azure`. Azurite (pg-proof) covers the versioned erase end to end and the unversioned refusal.
Azurite has no soft delete, and **a run against a real Azure storage account is still owed**; the plan is
[azure-real-account-proof.md](azure-real-account-proof.md).

## Summary sentinels (in-service erase only)

Design: [operator-erase-summary-workers.md](design/operator-erase-summary-workers.md) (rev 6). Bob Costas writes
`…/s={sid}/summary/{short,long}.json.enc` with conditional requests (`If-None-Match: *`, or `If-Match` on the ETag it
read). A request already sent can still land after the erase. The in-service worker (`buildSelfhostEraseRuntime`)
therefore passes `summarySentinels`. The standalone Job and the location-based CLI do not, and are unchanged.

For every session directory in the plan, before any other deletion, the worker does the following, one directory at a
time. The plan's directories come from storage discovery, which counts versions and delete markers. The eraser also
accepts `knownSessionDirs` (for example from `session_index` manifest keys) and unions them in, but the in-service
worker does not pass them yet (`selfhost-runtime.ts`, TODO): the SQL side does not expose the scope's manifest keys, so
today the fenced set is storage discovery only. A directory with no version left at all is therefore not fenced.

1. Takes Bob's own summary locks for both keys, EXCLUSIVE and in C order, on one dedicated transaction (`summaryLockPort`:
   `pg_advisory_xact_lock(hashtextextended('96bulls:summary:' || key, 0))`, the full object key including the key
   root and org). It takes no GLOBAL, org or per-session lock. A handler inside its HEAD/PUT loop holds that lock, so
   this step waits for it.
2. Installs a fresh sentinel at each key: a single-part conditional PutObject whose body is constant apart from a
   per-install random nonce, with metadata `summary-erased: v1` (`summary-sentinel.ts`). It uses `If-None-Match: *`
   when there is no current object, otherwise `If-Match` on the listed current ETag. A 409 or 412 re-lists the key and
   decides again. Any other failure fails the run, because an ambiguous outcome is never proof.
3. Purges every other version and delete marker in the directory by exact version id. It never deletes the pinned
   sentinel, and it respects the successor cutoff.
4. Re-enumerates the directory. The directory is settled only when nothing but the two pinned sentinels remains and
   both are current. The worker runs at most `SENTINEL_ROUNDS` rounds; an unsettled directory leaves the run
   unverified and keeps the pointers.
5. Releases the locks.

Verification then accepts exactly the pinned sentinel versions, each still current, and nothing else.

Counts. Each rerun (a retried erase pass, every re-verify sweep pass) installs fresh sentinels and purges the previous
ones. A replaced sentinel is not a late object: `versionsDeleted` and `transcriptObjects` leave out a version this run
installed and any version at a summary key whose listed size is exactly the sentinel's constant size (51 bytes; a
summary envelope is always larger), and report them as `summarySentinelsReplaced`. A sweep pass with no late write
therefore settles `lateObjects: 0` and does not pull the next pass forward. Size is used only for this count, never as
proof; a version listed without a size is counted.

A request sent earlier with a fixed condition gets 412 at the store. The sentinel ETag is the MD5 of a nonce body, so
no writer read it before. Active legacy code is different: it re-HEADs and would If-Match the sentinel's own ETag (the
negative-control tests). The lock drain and the separate database cutover exist because of that case.

Refusals (exit 2 codes, prefixed `session_erase_`):

| Code | Cause |
| --- | --- |
| `summary_target_evidence_missing` | A known directory has no version at all |
| `lifecycle_expires_key_root` / `lifecycle_unreadable` | A bucket lifecycle rule (Expiration, NoncurrentVersionExpiration, ExpiredObjectDeleteMarker) can reach the key root |
| `summary_sentinel_encryption_unsupported` | The bucket default encryption is not none or AES256, or the writer sends request-level KMS. AWS documents the ETag as the body MD5 only for SSE-S3 or unencrypted single-part PUT |
| `store_not_versioned` / `versioning_unreadable` | Bucket versioning is not Enabled |

The eraser identity additionally needs `s3:PutObject` on `<keyRoot>/*/summary/*.json.enc`, plus
`s3:GetBucketVersioning`, `s3:GetLifecycleConfiguration` and `s3:GetEncryptionConfiguration`. It needs no
`GetObject`, because the sentinel is identified by the version id the eraser created. On Azure the same step uses a
conditional Put Blob (metadata `summary_erased`). Azure lifecycle management policies are not read yet.

### Rolling out 96bulls 0007 (lockstep)

`0007_summary_erase_cutover` removes every direct privilege of the runtime role on `sessions.session_summaries`.
Every Bob Costas release before it reads that table directly, and every release after it reads
`session_summaries_runtime` and writes through `summary_publish_v1`, which exist only from `0007` on. So:

1. Apply the migration first, then roll out the services image. Between the two, summaries are down: an old Bob fails
   before any object request, and its jobs retry. Ingest is unaffected.
2. There is no image rollback past `0007`: an older image cannot write summaries on a migrated database. Roll forward
   instead.
3. Only after every Bob and Referee replica runs the new image may the owner attest it and select the worker
   transition.

### The worker transition on an install that already has receipts

On a `preexisting` install where summary or status workers have run, every erase begin and retry refuses
(`RH013`, 503 `unsupported_storage`) until the owner selects the worker transition
(`supabase/operations/operator_erase_select_worker_transition.sql`). Since `20261222010000` the transition is
selectable whatever receipts exist: in one transaction it reclassifies every `in_progress` or `failed` `zero_worker`
receipt as `legacy_unverified` and leaves `completed` receipts as they are (counts on the install mode). A run that was
in progress at the upgrade waits, fenced, until then; it is never completed as `zero_worker` (its completion is
withheld), and after the transition (with `SESSION_ERASE_WORKER_TRANSITION=1` and
`SESSION_ERASE_UNVERIFIED_OUTCOME=1` on ingest) the worker drains it to `erased_unverified`. A reclassified `failed`
receipt retries on the next DELETE as `legacy_unverified`.

## Limits

- **Versioned S3-compatible stores only** (AWS S3, MinIO, R2). It uses the
  shared strict paged primitive (`createS3Eraser` in
  `src/migration/neon-s3-erasure/eraser.ts`): ListObjectVersions plus
  DeleteObject by versionId, signed with SigV4. GCS, Azure and `fs` locations
  are refused (`store_not_versioned_s3`). `storeEraser` exists for tests and is
  not wired.
- **Bounded runs:** each target gets at most `maxRunsPerTarget` runs of at most
  10 000 versions or 100 pages each. A larger target ends with
  `incompleteTargets > 0` and `verified: false`. A rerun relists from the start,
  which is idempotent.
- **Concurrency:** at most `concurrency` targets in flight (1..16).
- **Credentials:** a separate eraser key (ListBucketVersions and
  DeleteObjectVersion on the key root), never the ingest writer's key, read
  from env or a mounted `_FILE`. Creating that key or policy is an IAM change
  and needs explicit owner approval. Nothing here creates it.
  Alternatively, on EKS Pod Identity, `SESSION_ERASE_S3_AUTH=role` with
  `SESSION_ERASE_AWS_ROLE_ARN`: the pod's own credentials only call STS
  (GetCallerIdentity, then AssumeRole of that role in `SESSION_ERASE_S3_REGION`)
  and every S3 request is signed with the dedicated eraser role's session
  (`src/session-erase/aws-role.ts`; see docs/operator-session-erase-runtime.md,
  "Eraser role on EKS Pod Identity").
  The Job validates the role exactly as the in-service runtime does: a role ARN
  is accepted when S3 uses `role` OR `SESSION_ERASE_OPENSEARCH_AUTH=sigv4`, so one
  shared configuration (S3 static key + OpenSearch sigv4 + role ARN) runs both.
  This Job erases S3 bytes only, so with a static S3 key it checks the ARN but
  never assumes the role. Every role refresh is bounded (each ambient/STS request,
  body included, 10 s; the whole refresh 25 s, then `aws_role_refresh_timeout`),
  and a credential is resolved before any S3 request is sent, so a stalled STS
  call fails the run before any store call. Not on Azure: `SESSION_ERASE_S3_AUTH`
  and `SESSION_ERASE_AWS_ROLE_ARN` refuse as `azure_s3_settings_conflict`, and
  `SESSION_ERASE_OPENSEARCH_AUTH=sigv4` as `aws_role_azure_unsupported`.
- **Not covered:** a row not passed (another user's copy, an exporter machine
  whose row is missing); a date not given by `manifestKey` or `dates`;
  publication and derived copies (search index, publication generations,
  whose rows are refused with `location_publication_generation`);
  replica batch descriptors under `live-batches/v1/ws=…/o=…/`, which are a
  cloud transition artifact; anything written after the erase and not fenced
  by lane B.
- **Logs:** one line per run with counts and codes only. It never contains a
  key, an org, a workspace, a machine or a session id.
