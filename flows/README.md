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
  before a push); `ci.flow.ts` (this repo's lanes and the classifier).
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

The manual Trusted pipeline flow uses the repository's Blacksmith Linux runner
for the coordinator and Docker lanes, Blaxel for E2E, and the existing snapshot
gate for CI and PG proof. Select main and supply the reviewed commit's full SHA.
The workflow loads gate code from the main commit at dispatch and runs it with
the candidate as its working directory.

Before enabling the workflow, restrict the `trusted-pipeline-ci` environment
to main and require a reviewer to verify the named candidate is trusted for
credentialed CI. Candidate tests have Docker access on this disposable runner.
Supply the snapshot push/dispatch token as the environment secret
`TRUSTED_FLOW_GITHUB_TOKEN`; the run fails without it. It needs, on this
repository only: Contents read and write (push and delete `ci/<sha>`
branches), Actions read and write (dispatch, list, read logs of and cancel the
`ci.yml` and `pg-proof.yml` runs) and Workflows write (a snapshot whose change
touches `.github/workflows/` cannot be pushed without it). Keep it subject to
the repository's main branch protection. The Blaxel e2e is optional: with the
`BL_API_KEY` secret and the `BL_WORKSPACE` variable set it runs in a sandbox;
without either it is skipped, the report and job summary say "e2e skipped:
Blaxel not configured", and the gate passes on the other lanes.
