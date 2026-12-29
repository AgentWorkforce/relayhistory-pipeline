# Linear auto-update plugin

The session analysis completion hook queues explicit ticket IDs and GitHub pull-request URLs cited by the root human message. The runner also looks for ticket IDs in the recorded git branch. A live comment requires an unambiguous owner and explicit work group. Title similarity can produce a private owner inbox suggestion. No model runs for this plugin.

The bundled manifest and config template have an Ed25519 signature verified against the key pinned in the image source. The image carries the artifacts. The template exposes configuration for an approved first-party plugin.

## Dormant by default

The analysis hook reads `PIPELINE_PLUGIN_LINEAR_ENABLED`. The dedicated process entry point is `SERVICE=plugin-runner` and reads `LINEAR_PLUGIN_RUNNER_ENABLED`. Both flags require exact `true`. The runner requires explicit `LINEAR_PLUGIN_LIVE_WRITES=true` and a tenant install with `enabled=true` and `dryRun=false` to post or suggest. Configure one runner tenant with `LINEAR_PLUGIN_ORG_ID` and `LINEAR_PLUGIN_WORKSPACE_ID`.

The optional schema migration in `supabase/plugins/linear` is applied after the normal HoopDb chain when an operator provisions the integration. It creates the dedicated role without login credentials. `LINEAR_PLUGIN_DATABASE_URL` must connect as `bulls96_plugin_runner` with the normal pinned database TLS configuration. Run the normal HoopDb migrator again after installing the opt-in schema. It grants `linear_plugin_enqueue_v1` to the configured HoopDb runtime role, which can then enqueue completed jobs. The runtime role has no plugin table grants. The runner takes its Control endpoint from `LINEAR_PLUGIN_CONTROL_ORIGIN` (HTTPS) and an opaque tenant-scoped service bearer from `LINEAR_PLUGIN_CONTROL_BEARER`. The Linear provider credential is owned by Control.

### Rollout and rollback

Upgrade every service that runs the startup function gate to an image whose gate accepts the Linear enqueue grant before installing the plugin schema and running the post-install HoopDb migration. Once that migration grants `EXECUTE` on `sessions.linear_plugin_enqueue_v1(uuid,text[],text[])` to the runtime role, older images fail the startup gate with SQLSTATE `55000`.

For Supabase databases, apply the [updated function boundary bootstrap](../supabase/bootstrap/hoopdb_sessions_function_boundary_supabase.sql) before the post-install HoopDb migration. The older boundary rejects the enqueue grant with SQLSTATE `42501`.

Before rolling back to an older image, run the [Linear plugin down migration](../supabase/plugins/linear/20261228090000_linear_plugin.down.sql) or revoke that function's `EXECUTE` grant from the configured HoopDb runtime role.

## Control contract

Every request is a POST to `/internal/v1/pipeline-plugins/linear/{operation}` with a bearer and JSON envelope `{scope: {orgId, workspaceId}, input: {...}}`. Successful responses are JSON and use the shapes below.

| Operation | Input | Response |
| --- | --- | --- |
| `getConfig` | `{}` | `{enabled, dryRun, suggestions, optedOutUsers, optedOutTeams, optedOutIssues}` |
| `listIssues` | `{cursor: string \| null}` | `{issues: [{id, key, title}], cursor: string \| null}` |
| `getIssue` | `{key}` or `{pullRequest}` | `{issues: [{id, key, title}]}` |
| `findComment` | `{issueId, commentId}` | `{present: false}` or `{present: true, digest}` |
| `createComment` | `{issueId, commentId, aggregate}` | `{accepted: true}` |
| `updateComment` | `{issueId, commentId, aggregate, erasure}` | `{accepted: true}` |
| `deleteComment` | `{issueId, commentId, erasure: true}` | `{accepted: true}` |
| `publishSuggestion` | `{ownerId, sessionId, source, issueId, dedupeKey, score}` | `{accepted: true}` |

An aggregate is `{sessions: number, lastCompletedOn: "YYYY-MM-DD"}`. The comment carries the completion count and date. Its provider digest is SHA-256 of the actual UTF-8 comment body. A caller-supplied comment UUID is allocated once per ticket and work group and reused through retries. Control binds every read and mutation to its authorized tenant and issue, limits mutations to the integration’s own comments, and accepts cleanup for registered comments after an install is disabled.

Erasing a session queues asynchronous external cleanup through an existing erase fence. The plugin records each receipt after confirming the comment is absent or verifying the rewritten digest. An erase rewrite can change the completion date at the same count. Cleanup retires a comment if rewriting would increase the count, and queued contributions stay eligible for a later live update. Run cleanup until the pending receipts drain before retiring an install or revoking its provider credential. The base session-erasure receipt covers the pipeline’s existing artifacts. The plugin’s external receipt is recorded separately in the plugin database.

Control verifies that a suggestion's source session belongs to its inbox recipient
using the owner-scoped session read API. Suggestions require the
`GET /v1/sessions/{sessionId}/share-transcript` route. Enable it with
`READ_API_SESSION_SHARE_TRANSCRIPT_ENABLED=true` and include the verified
`<org id>/<workspace id>` pair in `READ_API_SHARE_VERIFIED_WORKSPACES`.

Erasure retracts the plugin's comment body so Linear replies survive. Control treats a verified retraction as absent
for the pipeline's cleanup receipt.
