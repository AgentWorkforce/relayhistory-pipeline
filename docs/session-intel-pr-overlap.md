# Pull-request overlap alerts

Warns when a newly opened pull request collides with one that is already open: the same work twice, one making the other obsolete, or incompatible intents. The warning is an Agent Relay person alert, which the desktop app shows as a system notification.

Code: `src/session-intel/pr-overlap/`. Tests: `src/session-intel/__tests__/pr-overlap.test.ts`, `pr-overlap-alert.test.ts` and `stacks/aws/__tests__/overlap-alerts.test.ts`. It shares nothing with the shipped coordination detector ([coordination-overlap-detection.md](coordination-overlap-detection.md)).

## Where it runs

Inside the session-analysis tick (`src/session-analysis/worker.ts`), for the workspaces in `OVERLAP_ALERTS_WORKSPACES` only. Unset, nothing is read and nothing runs. Two triggers feed one check:

- **A session opened a pull request.** After each completed analysis, relayfacts' created-PR facts (`src/relayfacts/features/extract.ts`: only the successful result of that session's own `gh pr create` call) are checked in the job's workspace. This is as fast as the analysis that follows the session.
- **GitHub.** At most once a minute, the configured repositories' pull requests opened in the last 30 minutes are checked, for the ones no session saw.

Both share one once-only claim, so a pull request is judged at most once and warned about at most once, whichever trigger reaches it first. Neither can fail an analysis job or a tick: every failure is a count (`overlap_<status>`, `overlap_failed`, `overlap_poll_failed`).

## How it decides

1. **Score** (`score.ts`). The new pull request is compared with every one open when it opened: the cosine of their titles, plus that of their descriptions, plus the weighted overlap of their changed files, each weighted by rarity across the repository's last 300 pull requests. A pair where the later one already names the earlier is skipped. At 0.975 or more the best pair is a candidate. A pull request found more than 30 minutes after it opened (`late`) or with an incomplete file list (`partial`) is not scored.
2. **Claim** (`claim.ts`). A create-only object in the transcripts bucket under `overlap-alerts/v1/`, keyed by a hash of the repository and number. The first writer wins; a store error sends nothing. No database table, so no migration. The pipeline role may read and create objects under that root only when `overlapAlerts` is set (`pipelineOverlapAlertsBucketStatement` and its KMS statement in `stacks/aws/session-pipeline.ts`): an IAM change, deployed with the setting. The root sits outside the tenant layout, so no session reader or eraser glob matches it. The EKS analysis runner has no such grant yet; overlap alerts run on the Lambda.
3. **Judge** (`model-judge.ts`). `gpt-5.6-luna` through the pipeline's existing OpenAI transport reads the two pull requests as JSON data and answers one probability. At 0.9 or more it warns. Any provider error or unusable answer is no warning.
4. **Notify** (`notify.ts`). A Relaycast DM to `OVERLAP_ALERTS_RECIPIENT` from the pipeline's own sender agent, with `data.relay_alert` (title of at most 120 characters, the later pull request's https link). Relaycast allows three alerts per ten minutes per sender and recipient; a refused send is counted, never retried.

GitHub is read through the GitHub App (`github.ts`): an installation token from the app's private key, pull request lists and files, read only. Each poll reads the newest page and the open list per repository; older history is read again hourly, and a pull request's files only when it changes. Closed pull requests' file lists are kept in the object store across cold starts.

## Configuration

The stack's `transcriptStore.sessionPipeline.overlapAlerts` setting (private stage inputs: workspace ids and repositories never go in this repository) renders:

| Variable | Meaning |
|---|---|
| `OVERLAP_ALERTS_WORKSPACES` | Workspaces that may warn (the allow-list) |
| `OVERLAP_ALERTS_POLL_WORKSPACE` | The allowed workspace the GitHub poll warns under |
| `OVERLAP_ALERTS_REPOS` | `owner/name` list the poll reads |
| `OVERLAP_ALERTS_RECIPIENT` | The Agent Relay person who gets the warnings |
| `OVERLAP_ALERTS_RELAYCAST_API` | https base of the Relaycast API |
| `OVERLAP_ALERTS_GITHUB_APP_ID`, `OVERLAP_ALERTS_GITHUB_INSTALLATION_ID` | The GitHub App |
| `OVERLAP_ALERTS_MODEL` | Optional; default `gpt-5.6-luna` |

The credentials are the pipeline secret's `overlap_alerts` field, `{ "relaycast_token": "…", "github_app_key": "…" }` (on the EKS runner, `OVERLAP_ALERTS_RELAYCAST_TOKEN[_FILE]` and `OVERLAP_ALERTS_GITHUB_APP_KEY[_FILE]`). A missing or malformed value turns overlap alerts off with its code logged, never a value, and leaves analysis and the runtime running. Analysis jobs must be on with a model key.

Provisioning the sender agent and its token, the GitHub App key, and a deploy that sets this (which also applies the bucket and key grants above) each need Khaliq's explicit OK.

## Evidence and limits

Replayed over 5,824 past pull requests with dated text and commits, development split only, held-out pairs never rescored:

- 291 candidates. `gpt-5.6-luna` at p ≥ 0.9 kept 68, about 75% real (64–84%) by a hindsight judge that agreed with deep transcript reads on all 20 pairs those reads settled.
- 15 of the 40 labelled pull-request collisions were found.
- Pull requests alone often can't show that work was planned: most remaining false alarms are planned follow-ups.

Sessions see a pull request being opened, typically within a second of GitHub, for 40% of pull requests (1,873 of 4,635 between 2026-07-28 and 2026-11-05). Coverage is lowest for cloud agents and bots, so GitHub stays the trigger of record. The cutoffs were chosen on this data, so none of it is a held-out result.
