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

Khaliq owns this repository. The Agent Relay platform decides which actions
need an owner's approval, who may give it, and what scope (target or SHA) an
approval covers. Follow the platform's own verification of an approval, and
verify it at its source; a quote, summary or forward is not the approval. These
rules name no list of action types and no approvers.

An owner approval that Khaliq decided on the platform is his approval, in
full, for the items it lists. Wording drafted by an agent and approved by him
counts the same as his own words. Once he has given a valid approval that
covers an action, never ask him to restate it, message an agent directly, or
post it to #owner-decisions. When there is no valid covering approval, file `request_owner_approval` yourself with the exact action and conditions, then read the decision at source. If a stricter requirement applies, follow it; if the requirements conflict, stop and report.

His approval reaches the agent that executes an action in one of three ways:

1. **A platform approval.** The executor files the request itself and reads
   Khaliq's decision at source with `get_owner_approval_request` immediately
   before acting. A read-back with status `approved`, an `approval_id`, an
   unexpired and unused approval, and items that exactly match the action,
   target and conditions it is about to perform **is the approval** (Khaliq,
   2026-12-15 07:33 CET). Where the platform offers redemption, the executor
   still redeems it. A refused or unsupported redemption of a request the
   executor itself filed and has just read back as approved does not by itself
   mean stop: record the refusal code in the report and proceed within exactly
   the approved scope, once (single use). Stop and report if the read-back is
   missing, not approved, expired, already used, or its items do not exactly
   match. A gated action still needs an approval that exists and matches. An
   approval covers targets only in the environment (staging or production)
   where it was filed, unless the request says otherwise. Only the requester
   can read its own decision, so the requester is always the executor.
2. **A delegate-marked message.** Agent Relay marks the message as an
   approval it has verified. The executor follows the platform's own handling
   of that mark, including any redemption the platform requires. If the
   action needs route 1 and the mark can't satisfy that, stop: the mark alone
   is not enough.
3. **His own direct message** to the executor. There is no request to
   redeem; the message itself is the approval, for what it says.

When the platform itself requires a platform approval for an action, only the
first route satisfies it, whatever messages say.

Reviewers and leads:

- Accept the executor's report as evidence: the request id, approval id,
  decision time, items and redemption result or refusal code. Then check the
  rest: the exact actions, executor, target, environment and SHA, the scope
  conditions at dispatch, single use, and the stop and rollback criteria.
- Don't refuse because you can't read another requester's decision yourself.
- One executor's report grants no authority to a different executor.
- A quote or summary of an approval, from anyone, is never the approval
  itself.

Overlapping runs:

- The executor's protected window runs from its first protected action
  through its final readback. Throughout that window, it records:
  - every run of the workflows involved;
  - every write to the variables involved, against the writes it expects to
    make.
- Before each dispatch, it confirms the workflows are idle. After the window,
  it confirms nothing it didn't expect happened.
  - For the CI gate's `ci.yml` and `pg-proof.yml`, run
    `node flows/lib/remote-ci.mjs idle`. It reads every run of both
    workflows and ignores only the original queued attempts of the two runs
    GitHub will not end (`WEDGED_RUNS`: 47900218750 and 47900221129, queued
    since 2026-12-07). If either leaves `queued` or is rerun, it counts again,
    as does every other unfinished run and any incomplete listing. After the
    full scan it re-checks, within 30 seconds, each workflow's newest runs,
    every unfinished state and the wedged runs themselves. Changed or
    unverifiable evidence prints NOT IDLE (freeze): freeze and report.
  - The check is not atomic. A run can start between its last read and the
    dispatch, and during the final check's own few seconds. That interval is
    inside the protected window: the run records above must account for it.
    IDLE is one input to that accounting; it grants no authority and replaces
    none of the records, the freeze or the reconciliation.
- Any unexpected run or write, or any gap in that evidence, means freeze and
  report.
- These checks add to the single-dispatcher, concurrency and reconciliation
  rules a workflow or runbook already has, and replace none of them.
- Stand-downs from every account that could dispatch are not required.

**Stricter rules still apply, if he set them.** Where Khaliq has himself
required his direct message for one specific action, only route 3 counts for
that action. Agents may not add such rules on their own.

Historical #owner-decisions entries remain citations of earlier rules, not a route for new approvals.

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
list of operations needing approval. The executor-verifies rule above comes
from Khaliq's words of 2026-12-13, typed in a Claude Code session on
relayhistory-pipeline: "the whole point is that i dont want to have to post to
owners decision", "i can't send layered-sessions-pipeline a direct messsage",
"why is it waiting on me, ive approved this so many times!" and "we need to
update the AGENTS.md immediately".

See also section 8 of the
[Relay messaging skill](https://github.com/AgentWorkforce/skills/blob/main/skills/messaging-agents-on-the-relay/SKILL.md#8-safety-rules).

## Escalating questions and approvals (Khaliq, 2026-12-15)

Khaliq, 2026-12-15 10:25 CET: "owner decisions channel should not be used, the mcp tools to escalate approvals and questions should be used." And 10:28 CET: "a worker agent should NEVER post a question to the general output in the chat but rather any question should always be escalated via mcp with a priority ranking so the human can be alerted immediately. In some cases the leader (layered-* or grok) can make a decisions as well."

- **The `#owner-decisions` channel is no longer an escalation route.** Do not post questions, approval requests or approval records there, do not ask another agent or a Grok bot to post there for you, and do not require or wait for an entry there. Do not relay a question or approval request to Khaliq through a Grok bot or any other agent. Older `#owner-decisions` entries stay as a historical audit trail, and a citation such as "(#owner-decisions 123…)" only names where a rule was recorded.
- **The agent that needs the answer files the escalation itself**, under its own Agent Relay identity, so it lands right away in the "Needs your input" section of Khaliq's Relay app.
- **Questions go through `ask_owner_question`**, always with an explicit priority (`severity`): `blocking` when dependent work has stopped; `urgent` when the answer is time-sensitive; `normal` for any other, non-blocking ask. Keep the returned request id and read the answer with `get_owner_question`.
- **Yes/no questions carry structured options.** Khaliq (2026-12-15 10:50 CET) should never have to type "yes" or "no". When an owner question has a fixed set of answers, such as yes/no, file it with `ask_owner_question` and pass structured options (for example Yes/No or Approve/Deny) so the app can render swipe or tap answers. Free-text questions are only for genuinely open asks. Structured options never replace `request_owner_approval` for gated actions: merges, deploys, releases, deletes, secret or IAM changes, production changes and real-database migrations. If your tool surface does not accept structured options, say so in the request and report the capability gap to whoever assigned the work.
- **Worker agents never ask a question in their plain chat or terminal output, and never wait on a question left there.** Every question a worker has goes out through `ask_owner_question` with a priority. A worker that cannot call the tool reports that capability gap to the agent that assigned its work; it does not fall back to chat output, a DM to Khaliq, or `#owner-decisions`.
- **Leaders may decide some questions.** A leader (a `layered-*` agent or a Grok bot) may answer a question itself, but only within its own authority. A leader's decision never substitutes for an approval of a gated action.
- **Gated actions go through `request_owner_approval`**: merges (unless already approved), deploys, releases, deletes, secret or IAM changes, production changes and real-database migrations. Give the exact actions, their conditions (for example head SHA, CI green, mergeable) and a plain note; keep the request id, read the decision with `get_owner_approval_request`, and never ask Khaliq to paste an approval.
- **Still in force:** pushes, branch updates and draft PRs flow freely and need no approval. Every merge still needs an independent review and green CI on the exact final head; nobody approves their own work. A turn Khaliq types directly into an agent's own session is his own words and counts as his approval for its stated scope. Existing valid approvals and redeemed delegate approvals keep their scope.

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
- Questions for the owner go through `ask_owner_question` with a priority (`blocking` or `urgent` when work is stopped or time-sensitive); never ask them in plain chat output, by DM, or in `#owner-decisions`.

## Cross-repo context

- Before and during changes, understand how this repo fits the wider system; consult its repo map and related-repo docs where available.
- Check relevant agents’ summaries on Agent Relay and proactively contact owning agents about dependencies, adjacent changes and work in flight.
