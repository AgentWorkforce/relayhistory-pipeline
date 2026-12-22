# Single-batch History grants

Self-host session ingest accepts these grants only when
`RELAYHISTORY_SELFHOST_SHEPHERD_BATCH=true`. The default is off. A grant
authorizes exactly one uncompressed JSON `POST /v1/delivery/batches` without
a query string. It carries no machine identity, read, sync, consent, erase
or status permissions.

## Trust boundary

Relay Control (AgentWorkforce/relay-control#607) is the sole enforcer of
the shepherd pin. It checks the primary identity, participant, user,
workspace, repository, active grant and capture mode before authorizing
the exact serialized event. The gateway and ingest depend on those checks.
Ingest cannot derive or verify the pin from a session ID, agent name,
origin string or event payload. Do not enable this path with an issuer
that signs caller-provided bytes or accepts an unpinned identity.

The bearer is `sh_hb_` followed by 43 base64url characters. An upstream
gateway must inspect the grant with `stage: "gate"` before forwarding the
unaltered request. Ingest always authenticates independently using the
existing Control service credential. It sends `{token, aud}` to
`POST /internal/v1/auth/shepherd-history-introspect` for atomic consumption.
No caching, redirects, retry or fallback to user authentication is permitted.

For ingest redemption, Control returns HTTP 200 with either `{active:false}` or exactly these fields:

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
without requeuing refused content. Control settles ordinary retry failures after 12 attempts and sweeps pending ciphertext older than 24 hours. Stop after that budget
and reconcile unconfirmed deliveries against the authorized reader.
Admission does not establish search visibility or override later deletion.

## Live sessions and session open

A committed manifest follows the same sealed notification path as ordinary
ingest. A queued item emits no notification. The read API independently
checks visibility and deletion fences when opening a session or following its
live stream. Use a separate authorized reader for those requests.

One event adds one upload to the manifest. The producer should bound the
number of events per session and rotate the session ID before the manifest
reaches the [canonical read limit](../live-sessions.md#long-sessions).
Keep the assigned session ID stable across delivery retries.
