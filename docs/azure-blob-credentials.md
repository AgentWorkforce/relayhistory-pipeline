# Azure Blob: credentials, endpoints and the startup self-check

Every Azure Blob path (the Locker services, the publisher, the session-analysis runner, the operator erase jobs and
the read API's analysis reader) authenticates through one chain (`src/shared/azure-credential.ts`), so the same
deployment works whether the storage account allows Shared Key or not.

## Auth mode

Each target has its own `<PREFIX>_AUTH` setting:

| Target | Setting | Key file / key, when Shared Key is used |
|---|---|---|
| Locker (ingest, read API, workers) | `LOCKER_AZURE_AUTH` | `LOCKER_AZURE_ACCOUNT_KEY` |
| Publisher | `INGEST_PUBLISH_AZURE_AUTH` | its key file |
| Session-analysis runner and the read API's analysis reader | `SESSION_ANALYSIS_AZURE_AUTH` | `SESSION_ANALYSIS_AZURE_ACCOUNT_KEY_FILE` |
| Operator erase | `SESSION_ERASE_AZURE_AUTH` | `SESSION_ERASE_AZURE_ACCOUNT_KEY_FILE` |

| Value | Meaning |
|---|---|
| `default` (unset) | An explicitly configured credential first: the account key, then the SAS socket (Locker only). With neither: workload identity (all of `AZURE_FEDERATED_TOKEN_FILE`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`), else managed identity (`IDENTITY_ENDPOINT` + `IDENTITY_HEADER`, else IMDS). A configured key always wins over identity variables a webhook or host injects for other purposes. To switch a key-based target to Entra, **remove its key setting** (the key Secret reference or `*_ACCOUNT_KEY_FILE`); `workload-identity` and `managed-identity` refuse a configured key (`azure_auth_conflict`) |
| `workload-identity` | AKS workload identity only. A key alongside is refused |
| `managed-identity` | A managed identity only (App Service / Container Apps `IDENTITY_ENDPOINT` + `IDENTITY_HEADER`, else IMDS; `AZURE_CLIENT_ID` selects a user-assigned identity). `IDENTITY_ENDPOINT` without `IDENTITY_HEADER` (Azure Arc's challenge flow) is refused. A key alongside is refused |
| `shared-key` | The account key only (it must be configured) |
| `sas-socket` | Locker only: a SAS leased from the local socket. The publisher refuses GC under it |

With an Entra identity (workload or managed), give that identity **Storage Blob Data Contributor** on the container
or the account. The read API needs only **Storage Blob Data Reader**. Presigned links are **user delegation SAS**,
signed with a key from Get User Delegation Key (included in Storage Blob Data Contributor), so nothing needs Shared
Key when the account has it disabled. With `shared-key`, presigned links stay service SAS.

**Deleting exact blob versions needs more than Storage Blob Data Contributor.** The analysis runner, the erase jobs,
publication GC and the self-check's probe cleanup delete exact versions. Contributor does not include
`Microsoft.Storage/storageAccounts/blobServices/containers/blobs/deleteBlobVersion/action`, and Azure refuses the
request with `403 OperationNotAllowedOnAutomaticSnapshot` (verified live, 2026-12-06: workload identity, Shared Key
disabled, versioning on). Give the identities of those services either:

- a custom role with Contributor's permissions plus that one data action (least privilege; verified live), or
- **Storage Blob Data Owner** (broader; also verified live).

```json
{
  "Name": "Agent Relay Blob Writer (version erase)",
  "IsCustom": true,
  "Actions": ["Microsoft.Storage/storageAccounts/blobServices/containers/delete", "Microsoft.Storage/storageAccounts/blobServices/containers/read", "Microsoft.Storage/storageAccounts/blobServices/containers/write", "Microsoft.Storage/storageAccounts/blobServices/generateUserDelegationKey/action"],
  "DataActions": [
    "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read",
    "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/write",
    "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/delete",
    "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/add/action",
    "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/move/action",
    "Microsoft.Storage/storageAccounts/blobServices/containers/blobs/deleteBlobVersion/action"
  ],
  "AssignableScopes": ["/subscriptions/<subscription>/resourceGroups/<group>"]
}
```

Without it, those services refuse at startup: the versioning probe reports `auth_refused` (runner
`blob_auth_refused`, erase `azure_blob_auth_refused`, exit 2). The self-check's own probe still passes, and its version
purge is best effort. With the account key, version deletes are allowed whenever Shared Key is.

Workload identity on AKS: annotate the ServiceAccount with `azure.workload.identity/client-id: <client id>`, label the
pod `azure.workload.identity/use: "true"`, and add a federated credential for the ServiceAccount's subject on that
identity. The webhook projects the token file and sets the three variables above. The token file is re-read on every
refresh.

Token requests to Microsoft Entra or the identity endpoint time out after 10 seconds (IMDS after 5), as a retryable startup failure that names the endpoint. A refresh that fails while the current token is still valid keeps using it.

## Endpoints and sovereign clouds

| Setting | Default | Use |
|---|---|---|
| `LOCKER_ENDPOINT`, `<PREFIX>_ENDPOINT` | `https://<account>.blob.core.windows.net` | A private endpoint's or a sovereign cloud's blob endpoint (https, or http to loopback only) |
| `AZURE_AUTHORITY_HOST` | `https://login.microsoftonline.com` | The Entra authority (for example `https://login.microsoftonline.us`, `https://login.chinacloudapi.cn`) |
| `AZURE_STORAGE_TOKEN_SCOPE` | `https://storage.azure.com/.default` | The storage token scope (an https resource ending in `/.default`) |

With a private endpoint, the pod must resolve `<account>.blob.core.windows.net` to the private IP, through the
private DNS zone `privatelink.blob.core.windows.net` linked to the cluster's VNet.

## Startup self-check

Before a service reports ready, it proves the operations it needs, against the real container and with its real
credential (`src/shared/azure-self-check.ts`):

| Service | Check |
|---|---|
| Workers, session ingest | write, read back, list, delete a probe under `<PIPELINE_KEY_PREFIX>/.self-check/<service>/` |
| Read API | list and read (nothing written) |
| Publisher | write, read, list, delete (once per process) |
| Analysis runner, erase jobs | list and read in their own `.runner-probe/` directory. Their versioning probe then proves write and version-delete |

In a versioned container, deleting the probe leaves a previous version, which the service then erases (best effort).

A failure prints one sentence naming the cause and the fix, then the process exits. For example:

```
Azure Blob self-check failed (write): Shared Key access is disabled on storage account "acct", so the storage account key cannot be used. Use workload identity or a managed identity instead (set the auth mode to default or workload-identity and remove the account key), and grant that identity "Storage Blob Data Contributor" on container "sessions" on storage account "acct".
```

The sentence never contains a key, token or SAS. The runner and the erase jobs keep their exit codes: `2` (refused, do
not retry) for authentication, permission or missing-container failures, and `1` / `4` for transient ones.

`AZURE_STORAGE_SELF_CHECK=off` skips the check (emulators, break-glass).
