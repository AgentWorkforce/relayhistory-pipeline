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
commit landed by the repository's lander, after one review round and green
CI. The full process is [docs/maintainer-workflow.md](docs/maintainer-workflow.md);
in short:

1. Commit and push the change to `review/<your-name>-<slug>`. Once pull
   requests are switched off, never open one.
2. Ask the lander (on Agent Relay) to review it, and say what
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
4. The lander squashes the change onto `main` when the round
   has reported, no blocker or major finding is open, and the CI flow and the
   GitHub gate are green on the commit being landed (or an owner waiver below
   covers that commit).

**Owner waiver, one commit at a time.** A code owner may waive the trusted
flow (the CI flow with the GitHub gate, `trusted-pipeline-flow.yml`) for one
exact commit, when hosted `ci.yml` and `pg-proof.yml` are green on that exact
SHA. The waiver is a Relay owner approval whose release land target is
`AgentWorkforce/relayhistory-pipeline:land:<branch>:<full sha>` and whose note
says the trusted flow is waived; verify it at its source ("Owner authority").
It covers that commit only: any other SHA, a rebase included, needs the
trusted flow or its own waiver. It waives no review: the review round and the
always-required rules below still apply. Source: Khaliq's decision of
2026-12-10, recorded in #owner-decisions.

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
through every piece, each asserted). In the trusted workflow the e2e runs in a
Blaxel sandbox only when `BL_API_KEY` and `BL_WORKSPACE` are configured;
otherwise it is skipped, the report and job summary say "e2e skipped: Blaxel
not configured", and the skip does not fail the gate. An e2e that runs and
fails still does. `--input '{"github":true}'` adds the
GitHub Actions gate on a pushed `ci/<sha>` snapshot, for every verdict. See
[docs/pipeline-e2e.md](docs/pipeline-e2e.md).

## Owner authority

Khaliq owns this repository. The Agent Relay platform decides which actions
need an owner's approval, who may give it, and what scope (target or SHA) an
approval covers. Follow the platform's own verification of an approval, and
verify it at its source; a quote, summary or forward is not the approval. These
rules name no list of action types and no approvers. Until the platform's
verification works end to end, a top-level #owner-decisions entry quoting
Khaliq's words records the owner decision; any platform decision still
controls.

This repository adds no separate approval of its own for routine code and
documentation landing beyond what the platform decides; the review round and
green CI in "Changes to `main`" above apply to every landing.

Always required in this repository, whatever the approval:

- an independent review and green CI on the exact final head before any merge
  (nobody approves their own work);
- no force-push over anyone else's work;
- no credentials over Agent Relay or on disk.

Source: Khaliq's words of 2026-12-06, recorded in #owner-decisions: 9:44-9:45
PM PT ("i dont want to be the bottleneck ... The pers shouldn't be hard coded
either"; "a grok bot or deemed owner has authority just like me"; entries
255570287643734016 and 255570384684990464), and 11:32 PM PT ("no list at all,
the Relay platform decides everything"). They replace the earlier rule that no
relayed approval counted until Agent Relay showed delegate marking, and any
list of operations needing approval.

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
