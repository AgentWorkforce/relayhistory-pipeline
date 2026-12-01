# Customer-owned Azure SAS delivery

The opt-in `SERVICE=azure-sas-receiver` accepts expiring container SAS leases
from a customer-owned issuer. It does not authenticate to Azure, create a
container, grant a role, use managed identity, read a Shared Key, or contact
Layered Agents. Installing source is not credential setup or deployment.
Use a newly built, reviewed services image containing this service. The earlier
Azure application proof and image do not qualify this new receiver or chart.

The wire envelope is the byte-preserved generic X25519/HKDF-SHA256/AES-GCM
implementation attributed in `src/azure-sas-receiver/SOURCE.json`. Its fixed
legacy HKDF info string is part of interoperability, not a dependency on an
AWS or Layered broker. Issuers can implement this published protocol directly.
Encryption protects delivery; possession of the public key does **not**
authenticate an issuer. Only the trusted authenticated delivery operator may
write to the private control socket.

## Pod integration

Use one receiver per application Pod. Set only these public receiver settings:

| Environment | Meaning |
| --- | --- |
| `AZURE_SAS_POD_UID` | Downward API `metadata.uid`; never a fixed copied UID |
| `AZURE_SAS_SUBSCRIPTION_ID` | Customer-reviewed subscription UUID |
| `AZURE_SAS_ACCOUNT` | Fixed Azure storage account |
| `AZURE_SAS_CONTAINER` | Fixed container |
| `AZURE_SAS_PERMISSIONS` | Exactly `r`, `rl`, `racw` or `racwl`; no delete |
| `AZURE_SAS_MAX_MINUTES` | Integer 15–60, default 15 |

Mount two distinct memory-backed `emptyDir` volumes. A non-root receiver init
process creates `/run/azure-sas/control` mode 0700 and `/lease/socket` mode 0750,
owned by its UID. Mount the private control volume only into the receiver.
Mount the lease volume's `socket` subdirectory read-only into the application
at `/lease/socket`. Run the app under a different UID with the shared socket
group. The lease socket is mode 0660. Applications receive only the scoped
SAS; no issuer parent identity, Azure CLI configuration or service-account token
belongs in these mounts or Pods. Directory and socket inodes contain no lease
values; values and private keys remain in process memory. This is not a
guarantee of immediate physical erasure by JavaScript or the kernel.

Use read-only roots, dropped capabilities, no privilege escalation, no projected
Kubernetes service-account token, and process core limit zero for **both** the
app and receiver. The receiver entrypoint sets its process core limit. Linux
v1 requires node-wide swap disabled and a cgroup v2 receiver with swap max/current
zero; a receiver-only cgroup cannot protect the sibling application's heap.
The runtime checks `/proc` and cgroup metadata and refuses unsupported nodes.
Memory `emptyDir` by itself is insufficient. Do not enable heap/profiling/debug
dumps, stream recording, token-bearing HTTP logs or credential environment.
This source does not change host settings or attest a customer's node policy.

Entrypoint modes (all run with the receiver's public environment):

* `args: [init]`: initialize/check only the two fixed memory directories.
* `args: [serve]`: serve the private and application Unix sockets; no TCP port.
* `/entrypoint.sh health`: the guarded receiver is reachable, even before a lease.
* `/entrypoint.sh ready`: a lease has more than 30 seconds left under wall and
  monotonic clocks.
* `/entrypoint.sh status`: public profile, pending flag, last accepted request
  ID and expiry; never the SAS.
* `/entrypoint.sh submit`: one bounded control frame on stdin, public reply on
  stdout; no TTY.

Use `health` for a native sidecar's startup probe, and `ready` for readiness.
Waiting for an initial lease in the startup probe can prevent the app from
starting before delivery. `SIGTERM` closes the owned sockets.

Serving is Linux-only and requires `/usr/bin/flock`. Before handling either
socket pathname, the receiver exclusively locks open descriptors for both
directory inodes. The fixed, nonblocking utility inherits a directory descriptor;
the receiver retains that same open-file description until listeners and cleanup
finish. Locks survive the utility's exit, release on receiver exit, and also
exclude a receiver using the same mounted inode in another network namespace.
No PID file, lockfile deletion or stale-lock reaper is involved. Never replace
these directories while a receiver is running.

A live legacy listener is refused even if it does not participate in locking.
Only an owned socket returning `ECONNREFUSED` is eligible for stale recovery;
timeouts and other errors fail closed. Cleanup checks recorded socket identity
and runs only once, so an older supported receiver cannot remove its successor's
socket. These are cooperative kernel locks inside the existing trusted receiver
UID/mount boundary; they do not protect against an actor already able to replace
that UID's directories or bypass the protocol. Native macOS transport tests are
skipped rather than disabling ownership; Linux transport tests exercise the real
kernel mechanism. A final services image still needs its own qualification.

The app's existing configuration remains unchanged: `LOCKER_PROVIDER=azure`,
account/container/endpoint and `LOCKER_AZURE_AUTH=sas-socket` plus
`LOCKER_AZURE_SAS_SOCKET=/lease/socket/lease.sock`. The canonical publisher uses
`INGEST_PUBLISH_AZURE_AUTH=sas-socket` and
`INGEST_PUBLISH_AZURE_SAS_SOCKET` instead. Neither permits a Shared Key fallback.
These settings do not add SAS or managed identity to unsupported brief,
analysis, erase, GC, presign or generic vendored routes.

## Delivery and issuer interfaces

Control is HTTP `POST /control` over the private Unix socket. JSON must be
valid UTF-8, have no duplicate keys and fit 32 KiB. Frames and plaintext have
closed schemas. One challenge may be outstanding; a second `prepare` refuses.

1. `{op:"prepare",uid,deadline}` uses the actual Pod UID and an absolute epoch
   millisecond deadline at most 60 seconds away. The response is exactly
   `{uid,publicKey,deadline}`. The key is raw 32-byte X25519, canonical base64.
2. `{op:"bind",uid,publicKey,requestId}` binds a new native-client request UUID.
3. `{op:"deliver",uid,publicKey,requestId,envelope}` attempts installation once.
   A matching attempt consumes its key, even if decryption or scope validation
   fails. Only a later-expiring valid lease replaces the held lease atomically.
   Success is exactly `{accepted:true}`.
4. `{op:"status",uid}` returns public status for reconciliation. An unknown
   delivery acknowledgement is not permission to replay the frame or reset a
   challenge. Inspect the same receiver before making a new explicit attempt.

The native client sends the customer issuer process this exact JSON on stdin:

```text
{schema:"azure-sas-issuer-request/v1",requestId,publicKey,deadline,
 profile:{uid,subscriptionId,account,container,permissions,maxMinutes}}
```

The issuer must apply its **own** configured target/identity allowlist; a request
is not authority to mint for an arbitrary subscription or container. It obtains
credentials under the customer's normal native authentication and returns only:

```text
{schema:"azure-sas-issuer-response/v1",requestId,expiration,envelope}
```

`envelope` has exactly `v:1`, `alg:"X25519-HKDF-SHA256-A256GCM"`, and canonical
base64 `epk`, `iv`, `ct`, `tag` (32-byte ephemeral key, 12-byte nonce, full 16-byte
tag). Seal this exact JSON plaintext to the one-time key, binding `requestId`:

```text
{provider:"azure",subscriptionId,account,container,permissions,expiration,sasToken}
```

The SAS has no leading `?`, uses HTTPS, container resource `c`, service version
`2023-11-03`, and exactly these 13 fields, each once:
`sp st se spr sv sr skoid sktid skt ske sks skv sig`. Expiry must match
`expiration`, fit the configured maximum lease TTL and delegation key interval,
and increase on renewal. Application lease `expiration`/`expiresAt` and SAS `se`
are canonical UTC RFC3339 with no fraction or 1–3 fractional digits, matching
the unchanged application's parser. A receiver will not install a higher
precision lease. The native client rejects such issuer response/status expiry
before delivery where possible. Provider delegation-key `skt`/`ske` metadata
can retain up to seven fractional digits; this does not widen the application
lease contract. All calendar validation and SAS `se` equality remain strict.
The handoff deadline
limits installation, not the lease lifetime. Leases expire under monotonic as
well as wall time, so moving the clock backward cannot prolong availability.
Only Azure validates signature/resource binding; local scope validation does
not replace a correctly configured, independently authorized issuer.

## Runnable native delivery and renewal

`src/azure-sas-receiver/delivery-client.ts` is a customer-operated Bun 1.4.2 CLI.
Supply a protected public JSON target, an absolute `kubectl` path and an
absolute executable issuer plugin. It never extracts credentials, creates a
Kubernetes Secret, sends a SAS in argv/env or retries an unknown delivery.
Subprocess stdout/stderr are bounded; failed outputs are not printed.

The target's exact fields are `schema:"azure-sas-delivery-target/v1"`, `context`,
`namespace`, `namespaceUid`, `deployment`, `deploymentUid`, `replicaSet`,
`replicaSetUid`, `pod`, `image` (repository at immutable digest),
`runtimeImageDigest` (observed receiver child/config image ID as exposed by
Kubernetes), and `profile` with the six fields above. Record actual current
values after installation; do not substitute names for UIDs. V1 supports a
Deployment→ReplicaSet→Pod chain and does not follow replacement Pods silently.

```sh
bun src/azure-sas-receiver/delivery-client.ts \
  --target /absolute/customer-public-target.json \
  --kubectl /absolute/kubectl --issuer /absolute/customer-issuer
```

For explicit bounded renewal add `--renew-for-seconds 3600` (60–3600). Each
handoff is bounded by 60 seconds and the remaining run duration; renewal starts
six minutes before the declared expiry. The same target's UID/owner/image
chain is re-read before each exec. Any failure exits rather than retrying,
changing identities or granting a new window. Supervise and reconcile this
native process under the customer's operational policy. Its stdout contains
only accepted public request/Pod/expiry receipts; no raw issuer errors.
Kubernetes TLS verification is forced on and verbose HTTP logging is disabled;
the customer's normal secure context and credential plugin remain native.
For public inspection add `--mode inspect` instead of the renewal option.

The operator needs normal authenticated Kubernetes GET access to the named
namespace, Deployment, ReplicaSet and Pod, and exec delivery access to that Pod.
Kubernetes RBAC does not restrict `pods/exec` to one container: a transport
principal holding it has broader Pod execution authority than the client's
fixed receiver selection. Review that trust explicitly. The receiver itself
needs no Kubernetes API or Azure RBAC role. Keep issuer Blob rights separate
from this transport identity; no ARM administration or registry-push rights
are required in application Pods.

Missing issuer setup, identity policy, node admission, customer-specific image
publication, chart mounts or initial delivery is a real setup gap. A healthy
empty receiver is not a working authenticated application, and this source
does not qualify full customer functionality or production credential custody.

### Native Azure issuer plugin

The companion `scripts/azure-sas-native-issuer.ts` implements the issuer side
without Layered Agents. Give the delivery client an executable wrapper that
fixes public policy and the installed native Azure CLI, for example:

```sh
#!/bin/sh
exec /absolute/bun /absolute/source/scripts/azure-sas-native-issuer.ts \
  --policy /absolute/customer-public-issuer-policy.json --az /absolute/az
```

The policy is public configuration, not a token or identity grant:

Install the issuer wrapper, program and policy under a protected path owned by
root or the dedicated issuer UID. The policy must be a regular file owned by
root or the effective issuer UID, without group/world write permissions (use
`0600`; `0644` is also allowed because it contains public identity metadata).
Give the wrapper a fixed **canonical absolute** policy pathname: resolve OS
aliases such as macOS `/etc` before configuring it. Symlinked policy paths are
refused. Each ancestor must be owned by root or the issuer UID and prevent
untrusted replacement; a trusted-owner sticky ancestor is allowed only when its
next entry also has a trusted owner. Prefer a dedicated `0700` directory.
The loader checks the opened descriptor's owner, mode, type and bounded size
before reading; nonblocking open makes FIFO/device mistakes fail closed.

Do not grant another principal write, rename, ACL modification or equivalent
access to the wrapper, executable, policy or path ancestry. Unix owner/mode
checks do not attest platform ACLs or defend against the issuer UID/root itself;
the installation owner must preserve that boundary. A wrapper in a shared
writable workspace is not a supported fixed-policy installation. Changing a
policy is a trusted operator action, not a request-supplied override.

```text
{schema:"azure-native-sas-issuer-policy/v1",
 tenantId:<customer tenant UUID>,principalId:<dedicated issuer principal UUID>,
 subscriptionId:<customer subscription UUID>,
 profiles:[{account:<fixed account>,container:<fixed container>,
            permissions:"rl",maxMinutes:15}]}
```

Use the customer's already configured, dedicated native identity. The adapter
checks the policy, obtains only the Storage-audience token in RAM through that
CLI, requests a delegation key at the fixed Blob endpoint, validates returned
identity/expiry and seals the bounded SAS. It performs no login, IAM setup or
role assignment. Review its own source/policy and native authentication before
use; the receiver does not make a public requester into an authorized issuer.

Keep delegation-key permission at the storage account and Blob data permission
at the required container, for example a reviewed Storage Blob Delegator plus
the appropriate container-scoped Blob data role. A read-only receiver does not
need a data Contributor credential in its Pod. The issuer principal's effective
RBAC remains a separate customer configuration; an OAuth audience or source
policy cannot reduce an overprivileged parent identity's permissions.
