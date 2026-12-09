# 0004: Desktop uploads go straight to S3 through the upload inbox

**Status:** accepted for implementation (Khaliq, 2026-11-11, relayed by lead-desktop; the exact AWS/IAM/flag actions below still need his own OK each)
**Supersedes:** the "Production AWS: S3 only" clause of
`docs/decisions/0001-production-data-plane.md` (S3 stays the only data store;
STS-minted upload roles, SQS plus a consumer Lambda and KMS grants are added
for ingest); the rest of 0001 stands.

**Source:** the brief lead-desktop relayed on 2026-11-11, which carried
Khaliq's decision and the frozen contract choices.

## Context

Today every desktop delivery goes through the Cloudflare Worker
(`POST /v1/delivery/batches`, `acceptBatch` at `src/session-ingest/app.ts:587`).
The Worker authenticates the request, prepares it, writes an admission inbox
object and enqueues it (`enqueueAdmission`, called at `app.ts:611`, defined at
`src/session-ingest/async-admission.ts:240`). Supabase is on that path for the
identity and privacy-journal reads. The upload bytes therefore cross two
services that do not need to carry them.

The goal is to take Supabase and the CF Worker off the upload hot path. The
desktop writes the delivery straight to S3, and this pipeline admits it
asynchronously through the admission path it already has. RelayHistory Cloud
(RHC) is retired last, after the hosted pipeline carries all traffic.

## Decision

1. **Flow.**
   1. relay-control mints short-lived credentials scoped to one tenant prefix,
      together with a signed witness carrying the user's privacy-journal seq.
   2. relay-desktop PUTs one zstd-compressed delivery request per batch under
      that prefix, create-only.
   3. An S3 notification feeds SQS, and a consumer Lambda re-validates the
      object.
   4. The consumer re-scrubs the object through the same preparation the
      Worker runs (`prepareDelivery`, `src/session-ingest/vendor/delivery/prepare.ts:581`)
      and hands it to the existing async-admission path.
   5. The desktop polls the admission status by upload key.
2. **Contract:** `docs/contracts/relay-upload-inbox-v1.md` (frozen, with test
   vectors). The reference implementation is
   `src/session-ingest/upload-inbox-contract.ts`. Keys, the witness format,
   both credential response shapes, the status shape and the closed
   refusal-code enum are defined there and nowhere else.
3. **Naming:** the area is called the **upload inbox** everywhere. The key
   namespace is `<keyRoot>/.upload-inbox/`. Its leading dot keeps it disjoint
   from tenant prefixes, as with `INBOX_NAMESPACE = ".admission-inbox"`
   (`async-admission.ts:75-80`). It is not the desktop's local
   `delivery_quarantine`. It is also not the `96bulls/upload-inbox/v1`
   candidate root used by the RHC auth store
   (`stacks/aws/rhc-auth-store-policy.ts:5`, `stacks/aws/transcript-store.ts:93`).

## Workstreams and owners

1. **relay-control credentials (relay-control owner).** This is the STS path. Hosted Cloud does not use it: it
   hands desktops **presigned** upload URLs (cloud#6244), signed by the presigned issuer user
   (`transcriptStore.uploadPresignIssuer: true`, #562). A hosted stage with the issuer and no
   `uploadControlRoleArn` creates no desktop-upload role at all (#592).
   - Add `POST /api/v1/workspaces/{ws}/relayhistory/upload-credentials`.
   - Assume the desktop-upload role with `sts:SetSourceIdentity` and a session
     policy limited to the caller's key prefix.
   - Mint the witness with the shared `UPLOAD_WITNESS_KEY`.
   - Answer 404 while `HISTORY_UPLOAD_DIRECT` excludes the caller.
2. **relay-desktop client (relay-desktop owner).**
   - Fetch credentials, and self-check the response with the contract rules.
   - PUT create-only with the checksum, KMS and witness headers; treat
     200 or 412 as Queued.
   - Poll admission status, and fall back to the HTTP POST path on 404 from
     control.
3. **Hosted pipeline Alchemy stacks (this repository).**
   - **Desktop-upload role (STS path only):** an IAM role that trusts only the control role,
     with `sts:SetSourceIdentity`. It may PutObject only under
     `96bulls/.upload-inbox/*`, with the session policy narrowing it further. It is
     created only when `transcriptStore.uploadControlRoleArn` is set. With
     `uploadPresignIssuer: true` and no `uploadControlRoleArn` (hosted, presigned
     uploads) there is no such role: the inbox wall admits the consumer, the eraser
     and the issuer user, and the plan contract accepts the upload inbox without
     `desktop-upload-role` only when the stage inputs say exactly that.
   - **Presigned issuer (hosted):** the `upload-presign-issuer` IAM user, whose
     presigned PUTs land under `96bulls/.upload-inbox/*` (upload-inbox.ts
     `uploadPresignIssuerPolicy`).
   - **KMS grant:** lets the uploading principal (the role, or the issuer user) encrypt under the bucket key.
   - **Second bucket notification:** Id `96bulls-upload-inbox`, prefix
     `96bulls/.upload-inbox/`, suffix `.json.zst`, `s3:ObjectCreated:*`. It
     does not overlap the existing manifest rule, which has prefix `96bulls/`
     and suffix `/manifest.json` (`stacks/aws/session-pipeline.ts:441-452`).
   - **Queue:** an SQS queue plus a DLQ with 14 days' retention and an alarm
     on depth. The visibility timeout is 6x the function timeout, the
     convention already used for the existing queue
     (`stacks/aws/session-pipeline.ts:166`).
4. **3-selfhost (AgentWorkforce/infra).**
   - Provide the equivalent role or credentials, the bucket policy and the
     Helm values for the self-host chart.
   - Self-host has no S3 notification, so the consumer finds objects by
     scanning (workstream 5).
5. **Consumer (this repository).**
   - **promoteUpload:** reads the object and applies the contract checks in
     their order: key, witness, binding, bytes, decode, prepare, account,
     origin.
   - **prepareForAdmission refactor:** extracts the part of `acceptBatch` that
     runs before admission, `prepareDelivery`, `assertTenantSegment` and
     `assertWithinBudget` (`app.ts:607-609`), so the Worker and the consumer
     share it.
   - **Upload-admission Lambda:** reserved concurrency 4, SQS batch size 1.
   - **Self-host scan root:** adds `<keyRoot>/.upload-inbox/` next to the
     `.admission-inbox` ListBucket scan
     (`src/session-ingest/selfhost-admission.ts:8`, `:46`).

## Rollout

- **Flag:** `HISTORY_UPLOAD_DIRECT` = `off` | `allowlist` | `on`. The default
  is `off`. Each new behaviour gets its own default-off flag.
- **Canary:** `allowlist` with one workspace first. Compare its admitted
  receipts and refusals against the HTTP path.
- **Widening:** widen organisation by organisation, then switch to `on`.
- **Worker:** retired last. Before that, the selection, reset, erase, limits
  and status routes it still serves must move elsewhere.

## Risks

- **Unscrubbed bytes at rest.** Inbox objects are the desktop's bytes before
  the server-side re-scrub, so for a while unscrubbed content sits in S3.
  Mitigations:
  - Only the consumer may read the prefix. The upload role is PutObject-only,
    and no reader role gets `.upload-inbox/*`. Today's reader and RHC-writer
    policies grant `s3:GetObject` on `96bulls/*/v1/*`
    (`sessionObjects`, `stacks/aws/transcript-store.ts:173`, used at
    `:1361` and `:1428`), which matches
    `96bulls/.upload-inbox/<org>/v1/...`. The workstream-3 stack change must
    add an explicit `Deny` on `96bulls/.upload-inbox/*` to every role except
    the consumer, or the layout must stop matching that wildcard; the
    prefix literal itself stays as frozen.
  - Erase must cover inbox objects and their outcomes (see Consequences).
  - A lifecycle rule expires inbox objects (implemented 2026-12-09, see
    "Addendum 2026-12-09: inbox lifecycle" below). A promoted or refused
    object is deleted by the consumer at once, and the bucket-wide
    noncurrent rule purges that version within 48 h. The inbox rule bounds
    the objects nobody promotes.
- **No content-length cap with STS.** A presigned POST can enforce
  `content-length-range`; STS credentials cannot cap object size. The
  consumer refuses objects over `MAX_DELIVERY_BYTES`
  (`src/session-ingest/vendor/delivery/delivery-contracts.ts:115`) before it
  decodes them, but storage abuse up to the credential lifetime is possible.
  Mitigations: per-tenant prefix scoping, the short TTL, and the lifecycle
  rule.
- **Role-chaining TTL and revocation lag.** Credentials chained from the
  control role last at most 1 h. A revoked user or device can keep writing
  until expiry. Admission still re-checks identity and privacy state, and the
  witness `exp` bounds what is accepted.
- **Receipt fidelity under Queued semantics.** The desktop gets "Queued"
  (200 or 412) instead of a synchronous receipt, so a receipt only exists
  after the consumer admits the batch, via the status poll. The status route
  must map refusals and outcomes faithfully. Today's route reads outcomes by
  origin and receipt (`app.ts:869-879`, `admissionStatus` at
  `async-admission.ts:460-468`).
- **Supabase pooling from AWS.** The consumer Lambda reaches Supabase from
  AWS for identity and journal reads. It needs the pooled (transaction-mode)
  connection, and reserved concurrency 4 bounds the connection count.
- **Live `AUTH_BACKEND` is unverified.** The production relayhistory-api
  Worker binds `AUTH_BACKEND` as a secret and no sanitized receipt of its
  value exists; the source default (`neon`) proves nothing about the live
  binding. The deployed RHC head accepts only `neon|dual|supabase`, and the
  S3 auth backend (RHC #319) is not merged. relayhistory-cloud-owner's
  condition, recorded here: the Supabase verifier bridge for the upload
  consumer stays gated until an operator supplies a sanitized receipt
  confirming `AUTH_BACKEND=supabase`. Until then the consumer must not assume
  Supabase is the identity authority for admission.

## Consequences for existing code

- **Admission-consumer key-prefix check.** The consumer accepts only messages
  whose key starts with `<keyRoot>/.admission-inbox/`
  (`src/session-ingest/admission-consumer.ts:73-74`). Upload-inbox events
  need their own entry point, `promoteUpload`. The existing check stays as
  is.
- **srv-writer grant shape.** The srv-writer object grant lists tenant data
  and the inbox-authority roots (`stacks/aws/transcript-store.ts:176-187`).
  The consumer needs read and delete on `96bulls/.upload-inbox/*`. That is a
  separate grant on the consumer role, not a widening of the srv-writer list.
- **The bucket-notification script refuses foreign targets.**
  `scripts/sessions-prod-bucket-notification.sh:80-82` refuses to `put`
  whenever the bucket carries a notification other than
  `96bulls-session-pipeline-manifests`, because `put` replaces the whole
  configuration. Adding `96bulls-upload-inbox` therefore needs that script to
  own both Ids, so that neither run deletes the other's rule.
- **Erase coverage.** The operator session erase is contract-only today and
  answers 501 (`src/session-ingest/session-erase.ts:1-15`). When it ships, it
  must cover upload-inbox objects and their admission outcomes, not only
  tenant data.
- **Unchanged by this decision PR:** `app.ts`, `async-admission.ts`, the
  Worker, the stacks and the vendored delivery files. This PR adds only the
  contract module, its test, the contract and vectors, this record and one
  line in 0001.

## Still needs Khaliq's explicit OK for each exact action

- Creating the desktop-upload IAM role and its trust policy, including
  `sts:SetSourceIdentity` (STS path only), or the presigned issuer user (hosted).
- The KMS grant for that principal.
- Adding the `96bulls-upload-inbox` bucket notification, and the SQS queue
  and DLQ.
- Deploying the upload-admission Lambda.
- Every `HISTORY_UPLOAD_DIRECT` change (`allowlist` entries, `on`).
- The STS session TTL.
- Pod Identity for the self-host consumer.
- The self-host Helm values.

## Addendum 2026-11-11: S3-compatible self-host stores

Self-host stores such as MinIO have no STS and often no KMS. The
`relay-upload-inbox-v1` contract keeps its id, and three amendments let such
a store use the presigned path:

1. **`kmsKeyId` is `string | null` and always present.** `null` is allowed
   only with `kind: "presigned"`, and it means the desktop signs and sends no
   SSE headers. `kind: "sts"` still needs a non-empty printable key id of at
   most 2048 characters.
2. **`endpoint` may carry a path prefix.** It is `null`, or an http(s)
   `scheme://host[:port]` with an optional path prefix, with no trailing slash
   after the prefix and no query, fragment or userinfo, at most 2048
   characters. relay-control emits it normalised, without a trailing slash. A
   non-null endpoint means path-style addressing for `sts`.
3. **501 `unsupported_by_backend`.** A backend without STS answers a
   `kind: "sts"` request with 501, and the desktop retries with
   `kind: "presigned"`. The 404 `history_upload_direct_off` meaning is
   unchanged.

The existing vectors are byte-identical. One new vector,
`credentials.presignedSelfhost`, covers a presigned body with a path-prefixed
endpoint and `kmsKeyId: null`.

**Consumer.** A new setting, `HISTORY_UPLOAD_INBOX_SSE`, is default-off. Unset,
`""` or `none` requires nothing. `aws:kms` refuses an object whose own HEAD/GET
metadata lacks `x-amz-server-side-encryption: aws:kms`, with the new terminal
refusal code `upload_unencrypted`, before the witness check. Any other value is
a startup error. `ObjectMeta` gains the optional `serverSideEncryption` and
`sseKmsKeyId` fields, which the S3 store fills only when the headers are
present.

**Hosted is unchanged.** Hosted bodies still carry a key id and
`endpoint: null`. Hosted SSE-KMS stays enforced by the bucket policy and the
PUT headers. Turning the consumer check on anywhere is a configuration change
under the same explicit-OK rule as the other settings above.

**Hosted requires `aws:kms` (2026-11-11).** The self-host default above stays
`none`. Hosted does not use it: with `HISTORY_UPLOAD_DIRECT_INFRA=on` the
transcript stage requires `transcriptStore.uploadInboxSse: "aws:kms"` in the
stage inputs and returns the consumer environment
`HISTORY_UPLOAD_INBOX_SSE=aws:kms` as `uploadInbox.consumerEnvironment`. Unset,
`""`, `none` or any other value refuses before anything is declared
(`stacks/aws/upload-inbox.ts`, `assertHostedUploadInboxSse`). With the flag
off the input is inert, but a value other than `aws:kms` still refuses.

**`sts:TagSession` before EKS role-chained activation.** relay-control reaches
the desktop-upload role by role chaining from its EKS Pod Identity session, and
Pod Identity supplies transitive session tags. The chained `AssumeRole`
therefore needs `sts:TagSession` in two places: the desktop-upload role's trust
policy (`desktopUploadTrustPolicy`, commit 809453d1) and the issuer's own
identity policy (relay-control's role, which this repo does not declare),
next to `sts:AssumeRole` and `sts:SetSourceIdentity` on the desktop-upload role.
Both must be in place before the role-chained path is activated.

## Addendum 2026-12-09: inbox lifecycle

**Gap.** The transcripts bucket's lifecycle had only the three bucket-wide
rules: noncurrent versions after 1 day, expired delete markers, and
incomplete multipart uploads after 1 day. Nothing expired a *current* object
under `96bulls/.upload-inbox/`. A promoted or refused upload was fine, because
the consumer deletes it (`src/session-ingest/upload-admission.ts:267`, `:316`,
`:408`) and the noncurrent rule purges that version within 48 h. An object
nobody promoted kept its unscrubbed bytes indefinitely. That covers a message
retried into the DLQ and never redriven, the flag off or excluding the tenant
(`:253`, `:258`), a queue message that expired before it was received, and a key
the notification's suffix never matched. Its status poll also answered `pending`
for ever (`:467`).

**Rule.** With the upload inbox declared (`historyUploadDirectInfra`), the
transcripts bucket gets one more rule, last, and the three bucket-wide rules are
unchanged (`stacks/aws/upload-inbox.ts` `uploadInboxLifecycleRule`,
`stacks/aws/transcript-store.ts` `transcriptLifecycleRules`). With the flag off,
the bucket renders byte-identical.

```json
{ "ID": "expire-upload-inbox", "Status": "Enabled",
  "Filter": { "Prefix": "96bulls/.upload-inbox/" },
  "Expiration": { "Days": 16 },
  "NoncurrentVersionExpiration": { "NoncurrentDays": 1 },
  "AbortIncompleteMultipartUpload": { "DaysAfterInitiation": 1 } }
```

**Why 16 days.** The current-object expiry must outlive every path that can
still read the object. Once the object is gone, `promoteUpload` acks the
message as `gone` (`upload-admission.ts:305`), and the status route answers 404
`upload_unknown`, on which the desktop stops polling
(`docs/contracts/relay-upload-inbox-v1.md` §5). The longest path is an operator
redrive at the last moment of the DLQ's retention:

- **The queue is a standard queue,** because S3 notifications cannot target
  FIFO. A dead-lettered message keeps its original enqueue timestamp, so the
  DLQ retention (`UPLOAD_ADMISSION_DLQ_RETENTION = "14 days"`) runs from the S3
  event, not from the move (AWS SQS developer guide, "dead-letter queues").
  The source queue's 4-day retention therefore adds nothing. A message that
  stays in the source queue unreceived for 4 days expires there; it is not
  moved to the DLQ, so it never gets a redrive.
- **One redrive pass takes up to 40 h after the DLQ message would expire.** A
  redrive (`StartMessageMoveTask`) runs for at most 36 h and re-enqueues each
  message as new, with a new message id and enqueue time. Each message then
  gets `UPLOAD_ADMISSION_MAX_RECEIVE_COUNT` = 8 receives, 1800 s visibility
  apart, about 4 h, before it dead-letters again.
- **So the bound is 14 d + 36 h + 4 h = 15 d 16 h after the event.** Lifecycle
  `Days` counts from the object's creation, and S3 rounds the due time up to
  the next 00:00 UTC. With 16 days the object therefore always exists for at
  least 16 days. The 8 h of margin also covers the delay between the PUT and
  the S3 event.

**16 is the shortest safe value with the current queue settings.** 15 days
(360 h) is under the 376 h bound. `assertUploadInboxExpiryCoversRedrive`
refuses a value that does not outlive the queue settings, so a longer DLQ
retention cannot ship without a longer expiry. A second redrive of the same
message after that point finds the object gone. That is intended: the inbox
copy ends there, and the desktop sees `upload_unknown`.

**Noncurrent 1 day and multipart 1 day.** Both are the minimum S3 accepts, and
both equal the bucket-wide rules. The inbox rule carries them itself so that
the inbox bound never depends on those rules staying at 1. No multipart upload
can still be live after a day: the desktop's STS credentials last at most 1 h,
and IAM refuses a presigned PUT whose signature is older than 1 h
(`PRESIGN_MAX_SIGNATURE_AGE_MS`). The bucket-wide
`remove-expired-delete-markers` rule already removes expired delete markers. S3
does not accept `ExpiredObjectDeleteMarker` in a rule that has `Days`, so it is
not repeated here.

**Privacy trade-off.** For an object nobody promotes, the raw, not yet
server-scrubbed bytes stay at rest for up to about 19 days, plus S3's
asynchronous lag:

- The current version expires 16 days after the PUT, rounded up to 00:00 UTC,
  so under 17 days.
- Its noncurrent copy is removed 1 day after that, rounded up again, so under
  2 more days.

Before this change the bound was "never". Promoted and refused uploads are
unchanged: under 48 h after the consumer's delete. Erasure still deletes inbox
objects explicitly (K-45).

**To go shorter,** shorten the DLQ retention. N follows it as
`ceil((DLQ days x 24 + 40) / 24)`, so a 4-day DLQ gives 6 days. That needs an
operational commitment to answer the DLQ depth alarm within the shorter window,
and it is a queue change through its own reviewed phase. Copying the object
elsewhere for a later redrive would keep the unscrubbed bytes longer, not
shorter, so that is not the way to go shorter. Self-host is not affected: it has
no SQS, its scan retries in place, and its store's lifecycle belongs to the
infra chart.

**Plan contract.** On a stage that already has the upload inbox, the change is
one `transcripts` update whose only changed property is `lifecycleRules`. It is
accepted only as its own "upload inbox lifecycle" phase: everything else must be
`noop`, the planned rules must be exactly the four built here, and the live side
must be exactly the three bucket-wide rules, in place. The live side may also
carry an earlier version of the inbox rule. In a first rollout, the rule rides
inside "upload inbox rollout" and is checked the same way. Removing the rule,
or changing it inside an "upload inbox update", is never accepted. Applying it
to production is a deploy and needs Khaliq's explicit OK.
Until that lone phase is applied, the contract refuses every other plan that
updates `transcripts`, because the lifecycle diff rides in each of them. That
includes an upload-admission code update and a pipeline role cascade, so the
lifecycle phase goes first.
