# flows

The relayflows that review and verify a finished change before
`layered-sessions-pipeline` squashes it onto `main`
([docs/maintainer-workflow.md](../docs/maintainer-workflow.md)).

| Flow | What it does |
| --- | --- |
| `ci.flow.ts` | classifies the change (`lib/classify.mjs`), runs the lanes it needs side by side (`lib/lane.sh`, `lib/fleet.mjs`), the full-pipeline e2e, and with `{"github":true}` the GitHub gate (`lib/remote-ci.mjs`) |
| `pipeline-e2e.flow.ts` | the full-pipeline e2e lane on its own (`e2e/pipeline/run.ts`), locally or in a Blaxel sandbox |
| `adversarial-review.flow.ts` | a reviewer fleet that sees only the patch, never its intent |
| `context-review.flow.ts` | a reviewer fleet that judges the change against what was asked |
| `reviewer.flow.ts` | one reviewer of either fleet, as its own run |
| `cloud-review.flow.ts` | one review round as an Agent Relay Cloud run (the lenses and briefs of the two fleets) |

```sh
npm ci                     # here, once
npm run -s check           # typecheck, flows check of every flow, budgets, helper tests
```

## Provenance

Copied from AgentWorkforce/relay-app `flows/` at `5316a98` (2026-11-12), and
kept close to it so fixes can move both ways:

- **Unchanged apart from names** (`relay-app.*` flow ids are `sessions-pipeline.*`):
  `lib/review-state.mjs`, `lib/state-dir.mjs`, `lib/check-findings.mjs`,
  `lib/check-budgets.mjs`, and their tests; pinned to the same `relayflows` /
  `@relayflows/surface` 2.0.59.
- **Trust changes** (docs/maintainer-workflow.md "Trust"): `lib/shell.ts` gains
  `LIB`/`FLOWS`, and `lib/fleet.ts`, `lib/review.ts`, `reviewer.flow.ts` run
  every gate script from there rather than from the reviewed tree's
  `flows/lib/`; `lib/fleet.mjs` binds a stop's delayed SIGKILL to the step it
  stopped (relay-app's copy re-reads the running step and can kill the next one).
- **Adapted**: the reviewer lenses in `adversarial-review.flow.ts`,
  `context-review.flow.ts` and `cloud-review.flow.ts` (this repo's deployments,
  Postgres and object stores in place of macOS/GTK/Windows; its conventions in
  place of the changelog and the Swift contract), and the "do not run" note in
  `lib/review.ts`; `lib/changes.ts` (this repo's machine-local dirs; the lane
  selector is `lib/classify.mjs`); `lib/remote-ci.mjs` (dispatches `ci.yml` and
  `pg-proof.yml`, and refuses secret-like files and production identifiers
  before a push; `idle` is the pre-dispatch idle check: a scan of every run of both
  workflows plus a bounded final freshness check, which ignores only the
  original queued attempts of the `WEDGED_RUNS` GitHub will not end, freezes
  on changed evidence and grants no authority); `ci.flow.ts` (this repo's lanes and the classifier).
- **New here**: `lib/classify.mjs` (path rules, optional Jev escalation),
  `lib/lane.sh` (credential-free lanes), `lib/publish-guard.mjs`,
  `lib/check-lockfiles.mjs`, `pipeline-e2e.flow.ts`, and their tests.
- **Not copied**: relay-app's review sizing (`sized-review.flow.ts`,
  `plan-review.flow.ts`, `lib/depth.ts`, `lib/plan.ts`,
  `lib/change-summary.mjs`) and the tests that need its `agent/review.sh`.
  `cloud-review.flow.ts` takes the round's depth in its input; the submitter
  that prepares that input (relay-app's `agent/review.sh`) belongs to the
  layered agent, not to this directory.

## Hosted full run

The manual Trusted pipeline flow uses a GitHub-hosted Ubuntu 24.04 runner
for the coordinator and Docker lanes, Blaxel for E2E, and the existing snapshot
gate for CI and PG proof. Select main and supply the reviewed commit's full SHA.
The workflow loads gate code from the main commit at dispatch and runs it with
the candidate as its working directory.

Before enabling the workflow, restrict the `trusted-pipeline-ci` environment
to main and require a reviewer to verify the named candidate is trusted for
credentialed CI. Candidate tests have Docker access on this disposable runner.
Supply the snapshot push/dispatch token and Blaxel key as environment secrets
`TRUSTED_FLOW_GITHUB_TOKEN` and `BL_API_KEY`, and set `BL_WORKSPACE` in the
environment. Keep the token subject to the repository's main branch protection.

### Test runner selection

Leave `CI_PIPELINE_TEST_RUNNER` unset until a dedicated disposable Linux x64
runner can run the Docker service and image tests inside an isolated guest.
Use a repository-specific label. Never mount the host Docker socket. Verify
that a second job starts with clean storage before enabling the label.

One disposable slot handles shard 1, the auxiliary tests and the PostgreSQL
credential probe. Other shards stay parallel on hosted runners. These jobs
use this label on main pushes, dispatched `ci/*`
snapshots and approved fast-path runs from main testing a commit on main.
Review-branch fast-path checks stay hosted. Pull requests and schema
release branches keep their existing hosted routing. Keep `CI_LINUX_RUNNER`
hosted because deployments and publishing also use it. Unset the test label
to restore hosted routing for new runs. Already queued jobs retain their labels.
The three jobs serialize on one slot. Queue time counts against the 120-minute
gate deadline. If the slot goes offline, cancel affected queued jobs manually
before retrying with hosted routing.
