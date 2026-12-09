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
    object is deleted by the consumer at once. The bucket-wide noncurrent
    rule makes that version eligible for removal within 48 h. The inbox
    rule, with the consumer's 14-day read deadline, bounds the objects
    nobody promotes.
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
under `96bulls/.upload-inbox/`. Promoted and refused uploads were fine: the
consumer deletes them (`src/session-ingest/upload-admission.ts` `removeUpload`),
and the noncurrent rule makes that version eligible for removal. An object
nobody promoted kept its unscrubbed bytes indefinitely, and its status poll
answered `pending` for ever. That covers four cases:

- a message retried into the DLQ and never redriven;
- the flag off, or excluding the tenant;
- a queue message that expired before it was received;
- a key the notification's suffix never matched.

### The rule

With the upload inbox declared (`historyUploadDirectInfra`), the transcripts
bucket gets one more rule, last (`stacks/aws/upload-inbox.ts`
`uploadInboxLifecycleRule`, `stacks/aws/transcript-store.ts`
`transcriptLifecycleRules`). The three bucket-wide rules are unchanged. With
the flag off, the bucket renders byte-identical.

```json
{ "ID": "expire-upload-inbox", "Status": "Enabled",
  "Filter": { "Prefix": "96bulls/.upload-inbox/" },
  "Expiration": { "Days": 15 },
  "NoncurrentVersionExpiration": { "NoncurrentDays": 1 },
  "AbortIncompleteMultipartUpload": { "DaysAfterInitiation": 1 } }
```

### Why 15 days: an enforced read deadline

The expiry must never remove an object that something will still read. Queue
timing cannot bound that, for three reasons:

- **A redrive starts a new message.** It assigns a new message id and
  enqueue time, and so a fresh 4-day source retention.
- **A redriven message can wait out that whole retention unreceived** whenever
  the consumer is not taking it: the mapping disabled, the flag off or
  excluding the tenant, or reserved concurrency saturated. Those are exactly
  the cases that leave an upload unpromoted.
- **An operator can redrive again,** and each redrive adds the same again.

Measured from object creation, one last-moment redrive alone gives:

| Step | Time |
| --- | --- |
| DLQ retention, counted from the original enqueue (standard queue) | 14 d |
| The move task | 36 h |
| The redriven message unreceived for the whole source retention | 4 d |
| 8 receives, 30 min visibility apart | 4 h |
| **Total (`uploadInboxUnenforcedHorizonHours`)** | **19 d 16 h** |

Repeated redrives have no bound at all.

So the deadline is **enforced in the consumer** instead. The hosted
upload-admission Lambda promotes an upload only while the object is at most
`UPLOAD_INBOX_MAX_OBJECT_AGE_MS` = 14 days old. Age is judged by the object's
own `LastModified`, which is its creation, so the notification delay is inside
it. The handler fixes the deadline, and a runtime factory cannot widen it.

For an older object the record acks `expired` (`promoteUpload`, before every
other check). The GET has already requested the body; it is cancelled before
the application consumes it. Nothing is written and **nothing is deleted**:

- **No stale delete.** A delete by bare key could hide a newer upload. Another
  worker may delete the key and a permitted create-only re-PUT recreate it
  while this worker is paused.
- **The lifecycle removes it instead.** The rule acts per version, on that
  version's own age.

A message that arrives later, after any number of redrives or any wait, finds
the object `expired` while it still exists, or `gone` once removed. It is never
promoted, and nothing races the lifecycle:

- Every promotion reads its bytes from a GET made before 14 days and ends
  within one function timeout (300 s).
- The deadline is judged against the consumer's clock; 5 min is allowed for
  skew.
- S3 makes an object eligible for expiry no earlier than creation + 15 days.

15 is therefore the shortest whole-day expiry for a 14-day deadline.
`assertUploadInboxExpiryCoversRedrive` refuses one that does not outlive the
deadline, and a deadline longer than the DLQ retention.

The deadline equals the DLQ retention. Any dead-lettered message for a younger
object can still be redriven into a promotion, provided the consumer receives
it before the object turns 14 days old. A redrive received later is acked
without promotion. Self-host passes no deadline: its store has no inbox
lifecycle and its scan retries in place.

### Correctness dependency: the desktop must re-send (OPEN, relay-app)

An upload acked `expired` or `gone` has no status. The status route answers
`pending` while an expired object still exists, then 404 `upload_unknown` once
the lifecycle removes it. The desktop today maps 404 to stop polling, "the
stored object stays queued" (relay-app
`desktop-core/src/history/destination/direct_s3/admission.rs`). An expired,
unpromoted upload is therefore a **silent loss unless the desktop re-sends the
batch**.

**Open item:** relay-app must track re-sending after `upload_unknown`. This
repository does not change the desktop. The coordinator is raising it with
relay-app.

To make the loss visible, the Lambda logs one line of codes and counts,
`{"outcome":"upload_inbox_unpromoted","expired":n,"gone":m}`, for every batch
that acks an upload as expired or gone. It carries no key and no tenant, and a
log metric filter can alarm on it. Three caveats on the counts:

- `gone` also counts an upload that erasure removed.
- A redelivery of a still-present expired object counts again.
- Every batch line carries `read_deadline_days`.

### Eligibility is not removal

S3 lifecycle is asynchronous. `Days` and `NoncurrentDays` decide when an object
becomes eligible, at the first 00:00 UTC on or after the computed time, and
AWS gives no deadline for the action itself (S3 user guide, "Expiring
objects"). The bucket is versioned, so removal of the bytes takes two steps:

1. The current-version expiry only writes a delete marker.
2. The bytes, now a noncurrent version, become eligible `NoncurrentDays`
   later.

For an object nobody promotes, the bytes therefore become eligible about
N + 1-2 days after creation (under about 17 days here), plus S3's lag at each
step, not N. Promoted and refused uploads are unchanged: their noncurrent
version is eligible within 48 h of the consumer's delete. Erasure still
deletes inbox objects explicitly (K-45).

These are eligibility bounds, not a physical privacy deadline. Any privacy
claim about the inbox needs independent deletion evidence: a periodic
read-only inventory of the prefix that reports the age of its oldest version,
current or noncurrent. See "Rollout" below.

### Noncurrent 1 day, multipart 1 day, delete markers

- **Noncurrent and multipart at 1 day:** both are the minimum S3 accepts, and
  both equal the bucket-wide rules. The inbox rule carries them itself so that
  the inbox bound never depends on those rules staying at 1.
- **No multipart upload is live after a day:** the desktop's STS credentials
  last at most 1 h, and IAM refuses a presigned PUT whose signature is older
  than 1 h.
- **Expired delete markers:** the bucket-wide `remove-expired-delete-markers`
  rule already removes them. S3 does not accept `ExpiredObjectDeleteMarker` in
  a rule that has `Days`.
- **No notification fires on expiry:** the lifecycle delete marker emits
  `s3:LifecycleExpiration:DeleteMarkerCreated`. The inbox notification
  subscribes only to `s3:ObjectCreated:*`, and the manifests rule never
  matches an inbox key. Both are tested.

### To go shorter

Shorten the deadline and the expiry together. The guard needs
N > deadline + about 10 min, and the deadline is at most the DLQ retention.
For example, a 4-day DLQ allows a 4-day deadline and N = 5. That needs a
commitment to answer the DLQ depth alarm within the shorter window, and the
queue change goes through its own reviewed phase. Copying the object elsewhere
for a later redrive would keep the bytes longer, so it is not a way to go
shorter.

### Plan contract: consumer first

The rule is declared only with the stage input
`transcriptStore.uploadInboxLifecycle: true`. It needs the upload inbox, and
it is inert with the flag off. On a stage that has the upload inbox, setting it
plans one `transcripts` update whose only changed property is
`lifecycleRules`. That change is accepted only as its own "upload inbox
lifecycle" phase, under these conditions:

- everything else is `noop`;
- the planned rules are exactly the four built here;
- the live side is the three bucket-wide rules, byte-identical and in place,
  optionally followed by an earlier version of the inbox rule;
- **the deadline is live in the consumer.** The capture's state snapshot must
  show the upload-admission consumer applied (`created` or `updated`), with
  `UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS=14` in its environment. The stack sets that
  marker with the deadline, and the handler refuses to run if the marker
  disagrees with its own constant. The deploy has no snapshot, so it is bound
  to the capture's state by the capture's version digest.

The phase is refused inside the upload inbox rollout and inside an upload
inbox update, so the consumer always ships first. Removing the rule is never
accepted.

### Rollout (deploys and queue polling need Khaliq's explicit OK)

Once the deadline ships, every existing inbox object older than 14 days can
never be promoted by hosted. Once the rule applies, every existing object older
than 15 days becomes eligible at once. So the order is:

1. **Disposition inventory, before the consumer deploy.** In an operator
   session, list every current version under the prefix:
   `aws s3api list-object-versions --bucket <transcripts bucket> --prefix 96bulls/.upload-inbox/`.
   Keep keys and tenant ids out of public records; report counts.
   - Every current object is at risk, because a promoted or refused upload is
     deleted by the consumer. Bucket them by age: more than 14 days old, 7 to
     14 days, and under 7 days.
   - Record queue depth with
     `aws sqs get-queue-attributes --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible ApproximateNumberOfMessagesDelayed`
     for the upload-admission queue and its DLQ. The oldest message's age is
     the CloudWatch metric `ApproximateAgeOfOldestMessage` (namespace
     `AWS/SQS`), not a queue attribute. The listing and these attributes are
     read-only.
   - **Matching objects to messages is not read-only.** Polling the queue or
     the DLQ, in the console or with `receive-message`, shows the S3 keys of
     the events it returns. It also hides those messages for their visibility
     timeout and raises their receive counts. On the source queue that brings
     a message closer to its `maxReceiveCount` and the DLQ. So the poll needs
     its own explicit approval, covering exactly which queues and how many
     receives, before it runs.
   - **Unmatched means UNKNOWN, never safe to expire.** A poll can show that a
     message exists, never that none does. A message may be in flight,
     delayed, hidden by another receiver, or just not returned by that
     receive. So every object not matched to a known message is classified
     UNKNOWN: it may be an orphan (hosted has no scan, so nothing would
     promote it), or it may still have a message.
2. **Decide each at-risk upload before anything ships.** Every at-risk upload,
   matched or UNKNOWN, needs one of two things:
   - **A durable recovery receipt:** evidence that the upload landed. That is
     an admitted outcome: the status route answers `admitted`, or there is a
     recorded `handed_off` status whose admission outcome is recorded as
     admitted. An arranged redrive or desktop re-send does not count until it
     has produced that receipt.
   - **An explicit authorized abandonment:** Khaliq's explicit OK for that
     upload, or for a named set of them, recorded with the counts.

   **Stop rule, per upload:** any upload with neither a receipt nor an
   authorized abandonment blocks the rollout. If the inventory cannot be
   completed, or the counts cannot be verified, **stop**: ship neither the
   deadline nor the rule.
3. **Deploy the consumer** ("upload inbox update": the code with the deadline,
   and the environment marker).
4. **Verify the deadline live.** Both checks are required; the state marker
   alone is not enough.
   - The applied state shows `UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS=14`.
   - A CloudWatch Logs query of the consumer's log group shows batch lines with
     `"read_deadline_days":14` written after the deploy time. An
     `s3:TestEvent` record is enough to produce one.

   If either check fails, stop.
5. **Set `uploadInboxLifecycle`, capture, and apply** the lone "upload inbox
   lifecycle" phase. The contract refuses it unless the capture's state shows
   the consumer carrying the deadline. The live log check from step 4 is still
   required, because the contract cannot see it.
6. **Gather deletion evidence.** Repeat the step-1 age inventory periodically,
   counts only, until the oldest version, current or noncurrent, is within the
   eligibility bound (about 17 days plus S3's lag), and keep repeating it.
