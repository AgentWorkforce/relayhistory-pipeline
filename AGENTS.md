# Agent operating rules for sessions-pipeline (codename 96Bulls)

Instructions for coding agents working in this repository. People contributing
by hand should read [CONTRIBUTING.md](CONTRIBUTING.md); the rules below apply
to them too.

**Which workflow you follow depends on who you work for, not on the files in
your checkout.** Pull requests are disabled on this repository. If the maintainers did not assign you the
work, propose it as a GitHub issue as [CONTRIBUTING.md](CONTRIBUTING.md)
describes, and ignore `docs/maintainer-workflow.md`. Follow
[docs/maintainer-workflow.md](docs/maintainer-workflow.md) only when this
repository's maintainers assigned you the work and your instructions say to
use the maintainer workflow.

## Changes to `main`

This section takes effect when Khaliq approves it in his own words; until then
the standing order of 2026-10-29 (direct pushes after two review passes, or a
pull request) stays in force. Under it, changes reach `main` only as one squash
commit landed by `layered-sessions-pipeline`, after one review round and green
CI. The full process is [docs/maintainer-workflow.md](docs/maintainer-workflow.md);
in short:

1. Commit and push the change to `review/<your-name>-<slug>`. Once pull
   requests are switched off, never open one.
2. Ask `layered-sessions-pipeline` (on Agent Relay) to review it, and say what
   was asked for. It runs one review round as Agent Relay Cloud flow runs (the
   adversarial and context fleets in `flows/`) together with the CI flow
   (`flows/ci.flow.ts`), reviews the exact final diff itself, and sends back
   the findings.
3. Fix every material finding together and push once. A fix push gets the CI
   flow and the GitHub gate. A **blocker or major** finding holds the landing
   and gets a re-review of its fix (the flows fail a round on either:
   `flows/lib/review-state.mjs` BLOCKING); so does any fix that materially
   changes the diff. Minor findings and nits are fixed forward in their own
   branch and round and do not hold a landing.
4. `layered-sessions-pipeline` squashes the change onto `main` when the round
   has reported, no blocker or major finding is open, and the CI flow and the
   GitHub gate are green on the commit being landed.

Before asking for a review, the author reviews the exact final diff in two
passes: an **adversarial** pass (security and trust boundaries, destructive
behaviour, credential exposure, data loss, races, error paths, compatibility
regressions, missing negative tests, assumptions that do not hold in
production) and a **contextual** pass (does it do what was asked, fit the
architecture, conventions, docs and operational model, and keep adjacent
consumers consistent). Run all the relevant checks available locally first.
Repeat both passes if a fix materially changes the diff. If you cannot complete
either review confidently, or a check fails, do not push for landing: ask for
help. Record both passes and the CI flow's report in the commit message or your
handoff. The review round does not replace them.

**CI is a flow, and it proves the whole pipeline.** `flows/ci.flow.ts` first
classifies the change (`flows/lib/classify.mjs`: plain docs under `docs/` that
no code reads are `none`; policy, prompt and runbook text and a contained area
are `targeted`; anything touching the ingest, a ledger, HoopDb, migrations,
contracts, the consumer, the read API, the stacks, shared code or `flows/` is
`full`), then runs the lanes the verdict needs side by side: the guards,
typecheck, the four unit shards and the aux job, pg-proof on PostgreSQL 15, 16
and 17, and the full-pipeline e2e (`e2e/pipeline/`, synthetic sessions driven
through every piece, each asserted). `--input '{"github":true}'` adds the
GitHub Actions gate on a pushed `ci/<sha>` snapshot, for every verdict. See
[docs/pipeline-e2e.md](docs/pipeline-e2e.md).

## What still needs Khaliq's explicit OK

Landing covers code and documentation only. Deploys, cloud resources,
credentials, IAM changes, and applying migrations to any real database still
need Khaliq's separate, explicit OK in his own words. See "Relayed approvals"
below for how to record that OK.

## Relayed approvals

Khaliq's verbatim approval, relayed in a top-level `#owner-decisions` entry by
the session that heard him directly, including a bot's own session, counts
for exactly the scope his words name. Read the original channel entry and
verify its sender and firsthand source. The entry records when he said it and
references the original message, chat or card. Record the quote and entry ID
with the action, without including secret values.

- His words must name the approved actions and targets. An entry that names
  the repositories, PRs or lane covers all actions within the scope he
  approved. A summary, forwarded quote or stale approval cannot establish
  that scope.
- The same entry carries approval to a rebase of the same PR within that scope
  when any changes to the approved patch are limited to conflict resolution.
  The exact new head must have fresh independent review and green CI. A
  qualifying rebase needs no new owner entry for its SHA.
- The standing rule reserves deploys the owner did not name, secrets or IAM,
  deletes, CODEOWNERS and approval-rule changes, reruns or dispatches on
  `main`, and anything else the owner reserved.

See also section 8 of the
[Relay messaging skill](https://github.com/AgentWorkforce/skills/blob/main/skills/messaging-agents-on-the-relay/SKILL.md#8-safety-rules).

## Other rules

- Never force-push `main` or another shared branch, and never rewrite `main`
  to hide a failure: own it with a prompt follow-up fix or a normal revert.
- Nothing credential-like on disk on any machine: no `.env`, no saved tokens.
  1Password is the system of record. The flows read tokens (`JEV_TOKEN`,
  `BL_API_KEY`) from the environment only, and the CI lanes run without them.
- `.96bulls/` (local secrets) and `.alchemy/` (plaintext state) stay
  gitignored; so do the flows' `.relayflow/` reports.
- The repository is public: no production identifiers anywhere new
  (`scripts/check-engine-identifiers.ts`, and the CI gate's added-line scan);
  operator docs go to the private ops repository.
- Scrubbing lives in the relayscrubber crate; no new scrub logic here.

## Agency and guidance

- Act autonomously on routine assigned work; ask forgiveness rather than permission. Preserve explicit production, release and credential gates.
- For guidance, ask the engineering leads, the agent that spawned you, or the layered owner on Agent Relay.
- Only a truly pressing or blocking question goes to `khaliq-gant` or `will-washburn` on Agent Relay.

## Cross-repo context

- Before and during changes, understand how this repo fits the wider system; consult its repo map and related-repo docs where available.
- Check relevant agents’ summaries on Agent Relay and proactively contact owning agents about dependencies, adjacent changes and work in flight.
