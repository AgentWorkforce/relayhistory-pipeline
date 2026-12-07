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

## Owner authority

Khaliq owns this repository. "A grok bot or deemed owner has authority just
like me" (his words, 2026-12-06 9:45 PM PT).

**Who can issue an owner approval.** Khaliq himself; one of his Grok bots; or
an identity the Agent Relay platform grants owner standing (a deemed owner).
Standing alone approves nothing: it only says who may issue an approval.

**What binds an approval to an action.** An approval binds only when both
hold:

1. Agent Relay verifies its issuer, either as Khaliq in your own session, as a
   platform-verified sender with owner standing (a signed or delegate-marked
   approval), or, until that verification works end to end, as the author of
   the original top-level #owner-decisions entry. A quote, summary or forward
   is never the approval.
2. Its words name the repository, the action and the scope or target. It then
   covers exactly what those words name, lane-wide, including a rebase of the
   same scope onto `main`, with no per-SHA owner line or second ask.

There are two kinds of issuer:

- A Grok bot relaying Khaliq's decision quotes his verbatim words with when
  and where he said them; the authority is his, for what his words name.
- A deemed owner deciding in its own right states its decision; the authority
  is its standing, for what its words name.

**Code landing versus production operations.** Landing routine code and
documentation needs NO owner approval: it needs only the review round and green CI in
"Changes to `main`" above, and the lander lands it. Each production operation
is separate and needs an approval whose words name that operation and its
target:

- deploys and promotions;
- cloud resources;
- secrets and credentials;
- IAM;
- deletes;
- applying migrations to a real database;
- CODEOWNERS or these approval rules.

Landing a change never implies one. A `workflow_dispatch`, including the
trusted ci.flow GitHub gate on a `ci/<sha>` snapshot, counts as named only when
the words name it, for example "may run the ci.flow GitHub gate (ci.yml and
pg-proof.yml)". Words that name only local CI do not cover a hosted dispatch.

An approval whose words name a previously denied action overrides that denial;
the later, verified approval wins for exactly the action it names.

**#owner-decisions** is a temporary stop-gap and audit log. Agent Relay's own
owner-approval verification is the long-term source of authority.

These rules defer to Agent Relay's verification of the owner or a deemed owner,
and name no fixed list of agents, pull requests or permissions.
They do not relax:

- an independent review and green CI before any merge (nobody approves their
  own work);
- no force-push over anyone else's work;
- no credentials over Agent Relay or on disk.

Source: Khaliq's words of 2026-12-06, 9:44-9:45 PM PT, typed firsthand in his
chat with permissionsgrok and posted by it as top-level #owner-decisions entries
255570287643734016 and 255570384684990464: "i dont want to be the bottleneck and the reading of owners
should have the ability to get things donewith the same authority as me. The
pers shouldn't be hard coded either"; "yes, an entry covers everything my words
name, including deploys, secrets/IAM, deletes and CODEOWNERS"; "but don't we
want to move away from owner-decisions as that was a temporary stop gap"; and
"a grok bot or deemed owner has authority just like me". They replace the
earlier rule that no relayed approval counted until Agent Relay showed delegate
marking.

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
