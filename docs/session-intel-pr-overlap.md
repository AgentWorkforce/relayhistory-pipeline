# Pull-request overlap alerts

Warns when a newly opened pull request collides with one that is already open: the same work twice, one making the other obsolete, or incompatible intents. The warning is an Agent Relay person alert, which the desktop app shows as a system notification.

Code: `src/session-intel/pr-overlap/`. Tests: `src/session-intel/__tests__/pr-overlap.test.ts`, `pr-overlap-alert.test.ts` and `stacks/aws/__tests__/overlap-alerts.test.ts`. It shares nothing with the shipped coordination detector ([coordination-overlap-detection.md](coordination-overlap-detection.md)).

## Where it runs

In the session-pipeline function, for the workspaces in `OVERLAP_ALERTS_WORKSPACES` only. Unset, nothing is read and nothing runs. Two triggers feed one check:

- **GitHub, on its own schedule.** A minute EventBridge rule (`session-overlap-alerts`, schedule group `overlapAlerts`) invokes the function with `{"overlapAlerts": true}`, and the configured repositories' pull requests opened in the last 30 minutes are checked. It does not depend on analysis jobs, so it runs where they are off.
- **A session opened a pull request.** When analysis jobs run, after each completed job, relayfacts' created-PR facts (`src/relayfacts/features/extract.ts`: only the successful result of that session's own `gh pr create` call) in a configured repository are checked in the job's workspace (`src/session-analysis/worker.ts`).

Both share one record store, so a pull request is judged once and warned about once, whichever trigger reaches it first. All overlap work in one invocation runs under a single 60 s deadline (`hook.ts` TICK_BUDGET_MS): every GitHub read, judge call and delivery takes its signal, and every wait is cut off when it fires, even if a dependency ignores it. Neither path can fail an invocation: every outcome is a count (`overlap_<status>`, `overlap_out-of-time`, `overlap_failed`, `overlap_poll_failed`), logged as `overlap alerts tick`.

## On EKS workers (no Lambda)

Where the pipeline runs as EKS workers with no session-pipeline Lambda, the same poll runs as its own service:
`SERVICE=overlap-alerts` on the services image (`src/session-intel/pr-overlap/service.ts`). It is default off
(`OVERLAP_ALERTS_ENABLED` exactly `true` runs it) and ticks every `OVERLAP_ALERTS_TICK_MS` (default 60 s).

- **Deployment, one replica, not a CronJob.** The GitHub reader keeps history and file lists in memory between
  polls; a fresh process each minute would re-read every open pull request's files and exhaust the installation's
  rate limit. A second replica is safe (the create-only records and leases stop double judging and double sends),
  only wasteful.
- **Storage:** `OVERLAP_ALERTS_S3_BUCKET` and `OVERLAP_ALERTS_S3_REGION`, EKS Pod Identity only. Objects go under
  `overlap-alerts/v1/` at the bucket root (not under the canonical key prefix). The role needs `s3:GetObject` and
  `s3:PutObject` on `<bucket>/overlap-alerts/v1/*`, `s3:ListBucket` on the bucket itself (unconditional, as the
  Lambda role has it), and, for an SSE-KMS bucket, `kms:GenerateDataKey` and `kms:Decrypt` on the bucket key with
  the encryption context limited to that prefix. Nothing else. Without `s3:ListBucket`, S3 answers 403 instead of
  404 for a record that does not exist yet, and every new alert would stop before judging. The service checks this
  at startup and refuses with `s3_missing_key_denied`. Later denials still fail closed: nothing is judged or sent
  without its record.
- **Secrets** (mounted files preferred): `OVERLAP_ALERTS_OPENAI_API_KEY_FILE`, `OVERLAP_ALERTS_RELAYCAST_TOKEN_FILE`,
  and `OVERLAP_ALERTS_NANGO_SECRET_KEY_FILE` (or `OVERLAP_ALERTS_GITHUB_APP_KEY_FILE`). The rest of the settings are
  the table above.
- **Egress:** `api.github.com`, `api.nango.dev` (Nango source only), `api.openai.com`, the Relaycast API base, and
  S3 and the Pod Identity endpoint.
- **Probes:** `/healthz` and `/readyz` on `WORKER_HEALTH_PORT` (default 8081), the session-analysis runner's
  contract. A tick is good when the poll read at least one repository and nothing failed. It fails when any
  repository read, judge call or delivery fails, or the deadline cuts it off. A Relaycast 429 is a throttle, not a
  failure, and a throttled skip is neither good nor failed. `/healthz` turns 503 `tick_failing` after 5 failed
  ticks in a row, or `loop_stalled` when no tick ends in time. `/readyz` is 200 only after the first good tick. The
  next good tick clears a failing streak. A refused setting exits 2 with its code; it is not retried unchanged.
- No database, no migration, no schema dependency.

## How it decides

1. **Score** (`score.ts`). The new pull request is compared with every one open when it opened: the cosine of their titles, plus that of their descriptions, plus the weighted overlap of their changed files, each weighted by rarity across the repository's last 300 pull requests. A pair where the later one already names the earlier is skipped. At 0.975 or more the best pair is a candidate. A pull request found more than 30 minutes after it opened (`late`) or with an incomplete file list (`partial`) is not scored, and an earlier one with an incomplete file list is never ranked.
2. **Records** (`claim.ts`). Create-only objects in the transcripts bucket under `overlap-alerts/v1/`, keyed by hashes of the repository, number and record name; the first writer wins and a store error sends nothing. No database table, so no migration. `verdict/<earlier>` keeps the judge's answer for that exact pair, so a pair is judged once. The stored verdict is the only authority: a holder that loses its create uses the stored answer (an unreadable one warns no one), and a judge answer that arrives after the tick's deadline is dropped, never stored. Judging and sending each run under a recoverable lease (`judge/<earlier>/lease/<n>`, `deliver/lease/<n>`, 120 s): only the creator of the next numbered lease acts, anyone finding a live lease stops (`judge-in-flight`, `delivery-in-flight`), and a holder that fails leaves no result, so the next poll after the lease takes lease n+1. With storage working, one judge call per pair and one send per pull request are in flight at once, across minute boundaries and racing triggers. `delivered` is written only after Relaycast accepts the alert.
3. **Judge** (`model-judge.ts`). `gpt-5.6-luna` through the pipeline's existing OpenAI transport reads the two pull requests as JSON data and answers one probability. At 0.9 or more it warns. Any provider error or unusable answer is no warning.
4. **Notify** (`notify.ts`). A Relaycast DM to `OVERLAP_ALERTS_RECIPIENT` from the pipeline's own sender agent, with `data.relay_alert` (title of at most 120 characters, the later pull request's https link). Relaycast allows three alerts per ten minutes per sender and recipient. A rate-limited (`rate-limited`) or refused (`notify-failed`) delivery is counted as such, never as a warning, and leaves no `delivered` record, so a poll after the lease tries again until 30 minutes after the pull request opened. If a send succeeds but writing `delivered` fails, the next holder after the lease can send it once more.

GitHub is read through the existing GitHub App (`github.ts`), read only. By default the installation token comes from cloud's Nango connection (`github-relay`, the same way cloud's clone path gets it): Nango hands out the token and GitHub is called directly. A directly held app private key is the alternative. Each poll gives every configured repository (at most 12) an equal slice of its budget, starting from a repository chosen by the clock, so one that stalls cannot starve the others, across cold starts too. It reads the newest page and the open list per repository; older history is read again hourly, and a pull request's files only when it changes. Closed pull requests' file lists are kept in the object store across cold starts, and at most 40 are fetched from GitHub per call while history fills. The fresh open list is the only authority on what is open: a pull request remembered as open that is missing from it has closed at an unknown time and is left out.

## Configuration

The stack's `transcriptStore.sessionPipeline.overlapAlerts` setting, with `schedules.overlapAlerts: true` (private stage inputs: workspace ids, repositories and the connection id never go in this repository), renders the minute rule and:

| Variable | Meaning |
|---|---|
| `OVERLAP_ALERTS_WORKSPACES` | Workspaces that may warn (the allow-list) |
| `OVERLAP_ALERTS_POLL_WORKSPACE` | The allowed workspace the GitHub poll warns under |
| `OVERLAP_ALERTS_REPOS` | `owner/name` list the poll reads |
| `OVERLAP_ALERTS_RECIPIENT` | The Agent Relay person who gets the warnings |
| `OVERLAP_ALERTS_RELAYCAST_API` | https base of the Relaycast API |
| `OVERLAP_ALERTS_NANGO_CONNECTION_ID` (+ optional `OVERLAP_ALERTS_NANGO_PROVIDER_CONFIG_KEY`, default `github-relay`) | The GitHub App's Nango connection |
| or `OVERLAP_ALERTS_GITHUB_APP_ID`, `OVERLAP_ALERTS_GITHUB_INSTALLATION_ID` | A directly held GitHub App (exactly one of the two) |
| `OVERLAP_ALERTS_MODEL` | Optional; default `gpt-5.6-luna` |

The credentials are the pipeline secret's `overlap_alerts` field, `{ "relaycast_token": "…", "nango_secret_key": "…" }` (or `"github_app_key"` with a directly held app; on the EKS runner, the `OVERLAP_ALERTS_*[_FILE]` variables). A Nango secret key can mint tokens for every connection in its Nango environment, not just this one; a dedicated read-only app is the narrower choice. A missing or malformed value turns overlap alerts off with its code logged, never a value, and leaves analysis and the runtime running. The judge uses the secret's `openai_api_key`; without it overlap alerts stay off.

Provisioning the sender agent and its token, the Nango secret key (or app key), and a deploy that sets this (which also applies the bucket and key grants above) each need Khaliq's explicit OK.

## Evidence and limits

Replayed over 5,824 past pull requests with dated text and commits, development split only, held-out pairs never rescored:

- 291 candidates. `gpt-5.6-luna` at p ≥ 0.9 kept 68, about 75% real (64–84%) by a hindsight judge that agreed with deep transcript reads on all 20 pairs those reads settled.
- 15 of the 40 labelled pull-request collisions were found.
- Pull requests alone often can't show that work was planned: most remaining false alarms are planned follow-ups.

Sessions see a pull request being opened, typically within a second of GitHub, for 40% of pull requests (1,873 of 4,635 between 2026-07-28 and 2026-11-05). Coverage is lowest for cloud agents and bots, so GitHub stays the trigger of record. The cutoffs were chosen on this data, so none of it is a held-out result.
