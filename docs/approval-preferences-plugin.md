# Approval preference shadow adapter

The team-owned `approval-preferences` manifest extends the static managed
adapter registry introduced at `706e2e1f4`. It is independent of the Relayfacts
flags and writers. It executes no model, accepts no customer code, and exposes
no pipeline database table or MCP tool.

After analysis commits, the adapter sends only the job's fixed organization and
workspace IDs and `limit: 200` to Control's
`POST /internal/v1/delegation/approval-preferences/sweep`. Control verifies the
tenant pair, reads its own canonical owner decisions, and owns all derived
storage, scoring, deletion and human reports. Analysis text is never a label.
The endpoint cannot supply actions or decisions, mint an approval or change an
existing request. The returned report remains shadow-only.

Activation requires all of these operator settings; none are configured by
this change:

- `PIPELINE_PLUGIN_APPROVAL_PREFERENCES_ENABLED=true` (exact match).
- `PIPELINE_PLUGIN_APPROVAL_PREFERENCES_SCOPES`, an explicit comma-separated
  allowlist of `orgUUID:workspaceUUID` pairs. An invalid entry disables the
  adapter; there is no wildcard or implicit all-workspaces setting.
- `APPROVAL_PREFERENCES_CONTROL_URL`, an HTTPS origin without credentials,
  path, query or fragment.
- `APPROVAL_PREFERENCES_SERVICE_TOKEN`, the dedicated service credential, from
  the existing operator secret mechanism. Never put its value in a manifest,
  source, transcript or log.

Control separately requires its shadow flag, service credential and workspace
allowlist. The human report has another default-off flag. This is a code-only
change; applying Control's additive migration, deployment and activation require
separate authorization.

The hook uses the registry's policy/admission boundary, with zero model tokens
and a fixed source-row budget. It sweeps once per tenant per analysis tick and
at most four admitted tenants per tick. Disabled or quota-refused tenants do not
consume that budget; failed HTTP attempts do. HTTP has a five-second deadline and refuses
redirects. Errors increment `plugin_approval_preferences_failed` and do not
invalidate completed analysis or skip overlap handling. Retry uses Control's
transactional cursor and idempotent derived writes. Other counters distinguish
control refusal, quota refusal and a successful HTTP sweep.

Session completions provide an opportunistic trigger, not a freshness promise.
Quiet workspaces need an operator backfill through the same authenticated
Control seam. No new scheduler, secrets, infrastructure or enabled defaults are
included. Source deletion and workspace/user erasure cascade in Control even
while this adapter is disabled; there is no local approval data to erase.
