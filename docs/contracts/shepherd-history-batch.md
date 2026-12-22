# Single-batch History grants

Self-host session ingest accepts these grants only when
`RELAYHISTORY_SELFHOST_SHEPHERD_BATCH=true`. The default is off. A grant
authorizes exactly one uncompressed JSON `POST /v1/delivery/batches` without
a query string. It carries no machine identity, read, sync, consent, erase
or status permissions.

The bearer is `sh_hb_` followed by 43 base64url characters. An upstream
gateway must inspect the grant with `stage: "gate"` before forwarding the
unaltered request. Ingest always authenticates independently using the
dedicated `RELAYHISTORY_SELFHOST_SHEPHERD_SECRET` bearer credential.
Provision the matching ingest credential in Control before enabling the flag.
Startup rejects a missing credential, fewer than 32 printable ASCII bytes,
embedded whitespace or reuse of `RELAYCONTROL_INTROSPECT_SECRET` after trimming.
Ordinary introspection retains its own credential. With the flag off the
dedicated credential is ignored.

Ingest sends `{token, aud}` to
`POST /internal/v1/auth/shepherd-history-introspect` for atomic consumption.
No caching, redirects, retry or fallback to user authentication is permitted.

Control returns HTTP 200 with either `{active:false}` or exactly these fields:

- `active:true`, `scope:"shepherd:batch"`, `sub`, `org`, `workspace`, `role` (owner, admin or member)
- `aud` matching the configured public History origin and `exp` in Unix seconds, at most 60 seconds ahead
- `capture_policy` with a valid v1 policy matching the required `X-Agent-Relay-Capture-Policy-Revision` header
- `sha256` in lowercase hexadecimal and `bytes` covering the exact request body

An inactive or mismatched grant returns 401. An unavailable or malformed
introspection response returns 503. Normal tenant, privacy, retention,
account and admission checks apply. The batch contains one ChatGPT upsert
of kind `history` or `session_event`, origin `relay-events:chatgpt` and
session ID `chatgpt-` followed by 64 lowercase hex characters.

The wire schema rejects unknown fields before normalization. It accepts only
the Control projection of a received or sent Relay message, a saved handoff
or decision, or fixed tool metadata with a status and duration. Tool arguments,
results, conversation envelopes and arbitrary metadata are refused. Message
and note text is bounded to 16 KiB. Control checks provenance and scrubs
that prose before minting the grant. Ingest cannot infer provenance from prose.

A 200 with `x-relay-admission: {"version":1,"state":"admitted"}` carries the
standard delivery receipt. Verify its protocol, batch, durable acceptance,
receipt ID and exact accepted and unsupported revision sets. An asynchronous
202 with `x-relay-admission: {"version":1,"state":"queued"}` carries only
`{receiptId,state:"queued"}`. To recover a pending or uncertain result,
send identical bytes using a fresh grant. A refusal for one attempt returns a retryable
503 because another attempt may still admit. Recovery reads the outcome
without requeuing refused content. Stop after the producer retry budget
and reconcile unconfirmed deliveries against the authorized reader.
Admission does not establish search visibility or override later deletion.

## Optional Control client certificate

For the self-hosted `SERVICE=session-ingest` process only, set both
`RELAYCONTROL_CLIENT_CERT_FILE` and `RELAYCONTROL_CLIENT_KEY_FILE` to
read-only mounted PEM files. Use a dedicated clientAuth leaf (for example
CN ingest-edge), optional issuer chain, and matching unencrypted private
key. Control authorizes the client identity. Mount only public CA
certificates in `NODE_EXTRA_CA_CERTS`. Issue the Control serverAuth leaf
from that CA with the exact service DNS name as a SAN. Configure
`RELAYCONTROL_INTROSPECT_URL` as the canonical HTTPS origin, with the
port when non-default. HTTP opt-ins do not apply in this mode.

Bun reads the client identity at startup and supplies it only on POSTs
to that origin's ordinary and shepherd introspection endpoints. Both
retain separate bearer credentials. Redirects and connection reuse are
disabled for these requests. Other outbound clients receive no client
key. The public CA environment variable has its normal process-wide
effect. Certificate, key or CA file changes require a pod restart.

With both client variables absent the existing transport remains in use,
including when only a public CA is configured. A partial pair, invalid key,
missing CA or disabled TLS verification prevents startup. Handshake and
server verification failures are retryable introspection outages (503).
Validate ordinary introspection over mutual TLS before enabling shepherd
grants. Never relax certificate checks to recover from a failed rollout.

## Pending recovery and privacy

Only the authenticated shepherd request path marks an internal inbox
header with `shepherd: true`. The consumer requires the corresponding
`/shepherd/r=<receipt>/` directory under the service-owned machine prefix
and the ChatGPT origin. Moving an inbox frame between the ordinary and
shepherd directories invalidates it. A caller-supplied origin or payload
field cannot select this path. Ordinary hosted and self-hosted deliveries
still use `/r=<receipt>/`, including deliveries with the same origin and
byte-identical content. Each path has its own attempts and outcomes.
The tenant's privacy journal and canonical ledger remain shared.

A fresh grant for identical bytes recovers the original receipt. For async
delivery, conditional creation of `shepherd-witness.json` in that receipt's
tenant-scoped directory reserves one inbox attempt before its content PUT.
The reservation holds the original upload time, random suffix, privacy
journal sequence and optional consent cap. It contains no message text.
Concurrent retries share one create-only inbox key. A retry never replaces
a pending attempt or tombstone in the shepherd directory.
If reservation succeeds but the content PUT fails, recovery can resume only
with the same privacy sequence and consent cap. An intervening reset fails
closed. Keep the reservation for the receipt lifetime. The normal consumer
rechecks privacy before applying a queued upload.

## Dead-letter recovery

After the consumer exhausts its attempt budget, a fresh valid grant for the
same upload can release **one** dead letter per receipt. The service records
the dead letter's version fingerprint in create-only `shepherd-redrive.json`
next to the witness, then conditionally replaces that exact DLQ marker with
a zero-byte marker. An interrupted release can resume against the same
version. The consumer is notified and its next scan also finds the original
inbox object. No new attempt key, privacy sequence, consent cap or upload
time is issued. The original claim, privacy and canonical delivery checks
still apply. A queued response (202) remains provisional.

A second exhaustion or a racing replacement marker returns unconfirmed
(503), without an admission header. Investigate the failure and verify the
receipt and tenant before standard operator redrive of the original inbox
object (remove only its live DLQ marker), or wait for the normal 14-day
marker expiry. Preserve the reservation, redrive record and inbox. Never
resubmit under a new receipt to bypass a privacy refusal. Upgrade all
consumers before enabling the producer so each recognizes released markers.

## Canonical delivery and upgrades

Use the normal canonical ledger. The S3 path supports synchronous and
asynchronous admission with `INGEST_LEDGER_LOG_COMMIT=off` (the default).
Startup rejects the combination of shepherd batches and log commit. An
append alone is durable, but the log materializer can subsequently refuse
the delivery after a policy change, deletion or conflict. Do not enable log
mode for streams receiving authenticated shepherd batches.

Update all replicas and consumers sharing the inbox before enabling
shepherds. Drain pending deliveries before switching admission modes.
A consumer that sees an open log for a marked item defers that item
without consuming the retry budget. It retries automatically after close.
After five minutes the self-host consumer logs
`ingest.shepherd_admission_deferred` once per tracked attempt with
opaque correlation tags and the error code. The S3 ledger checks
the stream at claim and commit for these deliveries. If there is an
existing open log, pause the producer and use the normal
[log rollback procedure](../design/s3-ledger-log-commit.md) to finish
materialization and close the stream before resuming.

Self-hosted ingest uses canonical inline delivery on both database
backends. The hosted buffered consumer and staged fan-out are outside
this path. A misconfigured consumer defers marked items before a claim.
The canonical SQL claim refuses buffered publication authority or buffered
batches for the organization. S3 refuses buffered mode and replays the
persisted committed batch or records an immediate canonical fast replay.

Only canonical delivery or its committed replay supplies the internal
commit evidence required for a shepherd HTTP 200. An admitted marker
in the shepherd directory without that evidence is unconfirmed even if its
outcome code is `accepted` or `replay`. Recovery returns 503 without
requeueing it. Reconcile such receipts against the authorized reader.
The ordinary delivery status endpoint retains its existing semantics.

## Live sessions and session open

A committed manifest follows the same sealed notification path as ordinary
ingest. A queued item emits no notification. The read API independently
checks visibility and deletion fences when opening a session or following its
live stream. Use a separate authorized reader for those requests.

One event adds one upload to the manifest. The producer should bound the
number of events per session and rotate the session ID before the manifest
reaches the [canonical read limit](../live-sessions.md#long-sessions).
Keep the assigned session ID stable across delivery retries.
