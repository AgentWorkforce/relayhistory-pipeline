# Session-intelligence advisor stage-0 soak plan

Status: **plan only; the 48-hour clock has not started**.

Scope is one privately resolved hosted org/workspace owned by AgentWorkforce.
This public document deliberately uses `<stage-0-org>` and
`<stage-0-workspace>` instead of production identifiers. It does not authorize
a deploy, migration, index build, control-row write, flag change, credential
change, notice, or workflow dispatch.

The purpose is to prove that the advisor can run for 48 uninterrupted hours in
our workspace without breaking ingest, summaries, or the read API, while its
alert rows meet the evaluation bars. Widening to any other tenant is a separate
decision after the report; passing this soak does not authorize widening.

## Fixed scope

This plan covers hosted-plan rows 6 through 8:

- the base advisor (`COORDINATION_ADVISOR_ENABLED`);
- the conflict classifier (`SESSION_INTEL_CONFLICTS_ENABLED`) only for replay
  rows that pass the M2-3 bars; and
- the advisory pull/ack route
  (`READ_API_COORDINATION_ADVISORIES_ENABLED`).

Rows 1 through 5/5b are prerequisites and must already have their own stage-0
evidence; they are not silently enabled here. In particular, conflicts do not
start unless current claims exist under a previously approved and soaked claims
pipeline and budget. The workspace/dashboard view is observation only and
requires its own prior route/setting approval if it is used.

Hosted-plan row 9 is excluded. M3-8 dropped server-side Relay DM in favor of
Desktop-local delivery, so `COORDINATION_ADVISOR_RELAY_DM_ENABLED` stays off and
no sender credential is created or changed. Desktop notification or P1
injection in a real install is a different, separately approved stage.

Code defaults and stack-input defaults remain off throughout. “Default on in
hosted” means only a gated value in the approved stage, never a repository
default change.

## Entry criteria

Do not request stage-0 actions until all entry criteria are attached to the
private execution packet:

1. The exact deployed commit has green full CI, pipeline e2e, and PostgreSQL
   15/16/17 proof, including flag-off golden and fail-open tests.
2. The M0-4 replay report covers every base-advisor class × urgency row. The
   M2-3 held-out replay and habit ablation cover every conflict row proposed for
   live use. A row that fails or has fewer than 20 adjudicated alerts remains
   SILENT.
3. `062000`, `062070`, and the migrations required by enabled claims,
   controls, and read routes are applied and verified through the guarded
   schema process. The standalone `session_directory(last_activity_at)` partial
   index is valid, ready, live, and definition-exact.
4. The conflict timing-gap fix is landed and its negative tests are green. A
   stale or unprovably current claim pair cannot produce HIGH.
5. The base advisor and claims pipeline have hard per-workspace caps. Khaliq has
   approved the model/provider and daily spend cap; the proposal records that
   decision as open today, so its absence blocks the soak.
6. The service and read route are restricted to `<stage-0-workspace>` through
   the hosted allowlist. No wildcard is allowed.
7. Dashboards can separate this workspace and report scan ticks, workspace
   failures, alerts by class/urgency, cap/cooldown outcomes, model calls/tokens/
   cost, read-API latency/status, and ingest lag without transcript content.
8. A named operator and rollback operator can observe the full window. The
   separately approved rollback actions below are ready before T0.

## Approval ledger

Each production action is a separate line in the request to Khaliq. One approval
does not imply another, and an approval for ON does not approve a later OFF or
restore action. The privately executed packet must bind every line to the exact
environment, workspace, commit, and value.

| action id | separately approved action |
| --- | --- |
| `S0-DEPLOY-ADVISOR` | deploy the exact advisor/read-route commit; no flag changes |
| `S0-SCOPE-ALLOWLIST` | set the hosted advisor/read allowlist to only `<stage-0-workspace>` |
| `S0-CONTROL-ADVISOR-GLOBAL-INSERT` | insert the global `advisor` control, enabled |
| `S0-CONTROL-ADVISOR-WORKSPACE-INSERT` | insert the stage-0 workspace `advisor` control, enabled |
| `S0-CONTROL-CONFLICTS-GLOBAL-INSERT` | insert the global `conflicts` control, enabled |
| `S0-CONTROL-CONFLICTS-WORKSPACE-INSERT` | insert the stage-0 workspace `conflicts` control, enabled |
| `S0-FLAG-ADVISOR-ON` | set `COORDINATION_ADVISOR_ENABLED=true` in this stage |
| `S0-FLAG-CONFLICTS-ON` | set `SESSION_INTEL_CONFLICTS_ENABLED=true` in this stage |
| `S0-FLAG-ADVISORY-ROUTE-ON` | set `READ_API_COORDINATION_ADVISORIES_ENABLED=true` in this stage |
| `S0-KILL-TEST-CONFLICTS-OFF` | update only the workspace `conflicts` control to disabled |
| `S0-KILL-TEST-CONFLICTS-RESTORE` | restore only that workspace `conflicts` control to enabled |
| `S0-KILL-TEST-ADVISOR-OFF` | update only the workspace `advisor` control to disabled |
| `S0-KILL-TEST-ADVISOR-RESTORE` | restore only that workspace `advisor` control to enabled |
| `S0-ROLLBACK-CONFLICTS-CONTROL-OFF` | conditionally disable the workspace `conflicts` control |
| `S0-ROLLBACK-ADVISOR-CONTROL-OFF` | conditionally disable the workspace `advisor` control |
| `S0-ROLLBACK-ADVISORY-ROUTE-OFF` | conditionally set the advisory read-route flag false |
| `S0-ROLLBACK-CONFLICTS-FLAG-OFF` | conditionally set the conflict flag false |
| `S0-ROLLBACK-ADVISOR-FLAG-OFF` | conditionally set the advisor flag false |

If a required control row already exists, replace the corresponding insert line
with a separately reviewed update line that states its current and proposed
values. Never use an upsert to blur insert versus update. Claims, regen,
dashboard, Desktop notices, and any other flags or controls require their own
packet and approvals.

## Baseline and clock

Collect a preceding 24-hour baseline with all three stage flags off. Record the
same weekday/traffic caveat if it is not representative. Baseline collection is
read-only and does not count toward the soak.

After the approved deploy, allowlist, controls, and flags are in place, perform
the kill-switch proofs below. T0 begins only after both approved restores are
read back and the next successful tick observes them. Run continuously for 48
hours. Capture signed or immutable metric snapshots at T0, T+2h, T+12h,
T+24h, T+36h, and T+48h.

Reset the 48-hour clock after any code deploy, model/classifier hash change,
cap or threshold change, allowlist change, unplanned service restart that loses
evidence, monitoring gap longer than one configured tick, or control/flag
change other than the planned pre-T0 kill-switch proofs. A stop does not resume
the old clock.

## Kill-switch proof before T0

The normal advisor interval is two minutes unless the approved stage pins a
different value. Use “one configured tick plus 30 seconds” below rather than
assuming two minutes.

1. Read back that global and workspace `advisor` and `conflicts` controls are
   enabled and that only `<stage-0-workspace>` is eligible. Confirm at least one
   successful tick and record its aggregate counters.
2. Execute only the approved `S0-KILL-TEST-CONFLICTS-OFF` update. Read the row
   back on a new connection.
3. Within one configured tick plus 30 seconds, prove that the workspace reads no
   claims and emits no conflict rows, classifier/model calls, or conflict
   delivery attempt. The base collision/overlap advisor continues normally.
   Leave conflicts off for one additional tick; any conflict work is a failed
   kill switch and blocks the soak.
4. Execute only the separately approved
   `S0-KILL-TEST-CONFLICTS-RESTORE` update, read it back, and prove the next tick
   resumes conflict evaluation.
5. Execute only the approved `S0-KILL-TEST-ADVISOR-OFF` update. Read the row back
   on a new connection.
6. Within one configured tick plus 30 seconds, prove that this workspace causes
   no new advisory writes, claims read, classifier/model call, or delivery
   attempt. Existing advisory rows may remain readable. Ingest, summaries, and
   unrelated read API routes must continue normally. Leave the control off for
   one additional tick; any advisor work is a failed kill switch.
7. Execute only the separately approved
   `S0-KILL-TEST-ADVISOR-RESTORE` update, read it back, and prove the next tick
   resumes. That tick establishes T0.

The failed-control-read path is tested in CI and non-production by making the
getter fail and proving the feature remains off. Do not manufacture a hosted
database failure for this soak.

## Metrics and thresholds

Evaluation bars are per class × urgency row, not pooled. A row cannot borrow
precision or sample size from another row.

| measure | pass threshold | stop/hold rule |
| --- | --- | --- |
| HIGH alert budget | no more than 5 alerts per 100 active coding sessions per day | stop the relevant conflict/advisor feature on any breach; the row cannot go live |
| LOW alert budget | no more than 15 alerts per 100 active coding sessions per day | stop the relevant conflict/advisor feature on any breach; the row cannot go live |
| HIGH dashboard precision | at least 0.70 with at least 20 adjudicated alerts | fewer than 20 is insufficient, not a pass; below 0.70 stays SILENT |
| LOW dashboard precision | at least 0.50 with at least 20 adjudicated alerts | fewer than 20 is insufficient; below 0.50 stays SILENT |
| adjudicator agreement | at least 0.80 for each evaluated row | below 0.80 blocks widening |
| HIGH before-harm performance | at least 50% of true alerts before harm and median lead at least 15 minutes | either miss blocks HIGH delivery |
| planned-fleet share | HIGH at most 20%; LOW at most 40% | breach keeps the row SILENT |
| habit-ablation precision drop | at most 0.15 | breach keeps the row SILENT |
| model spend | warning at 80% of the approved per-workspace daily cap; never exceed 100% | cap exhaustion must stop further calls; any call beyond the cap stops the soak |
| advisor tick health | no process crash; no two consecutive failed ticks; failed workspace ticks below 1% in every rolling hour | two consecutive failures or 1%/hour stops the soak |
| advisor integrity | zero cross-tenant reads/writes, zero cap bypasses, zero stale/unproved-current HIGH rows | any occurrence stops immediately |
| read-API p95 | no more than 10% above the 24-hour baseline and within the existing service SLO, whichever is stricter | breach in two consecutive 15-minute windows stops the route and soak |
| read-API error rate | no new error class and no increase greater than 0.1 percentage point over baseline | any auth/tenant error stops immediately; two consecutive 15-minute aggregate breaches stop |
| ingest lag | p95 no more than 10% above baseline and within the existing ingest SLO, whichever is stricter | two consecutive 15-minute breaches stop; any advisor-caused ingest failure stops immediately |
| fail-open isolation | zero ingest, summary, or unrelated read-route failure attributable to intelligence | any occurrence stops immediately |

“Unchanged” for read p95 and ingest lag means the relative thresholds above,
not visual judgment. Record baseline numerator, denominator, traffic, and the
existing service SLO with each comparison. Low traffic never turns missing
evidence into a pass.

For every alert, dashboard adjudication records class, urgency, true/false,
planned fleet, whether it preceded harm, and lead time. It must not expose or
copy transcript text into the soak report. Report counts and aggregate costs;
keep any evidence identifiers in private operator artifacts.

## Observation procedure

At every checkpoint:

1. Read back the exact deploy SHA, allowlist, flag values, and global/workspace
   control values.
2. Record active-session denominator and alerts by class × urgency, including
   rows suppressed by cooldown, cap, SILENT verdict, or kill switch.
3. Record ticks attempted/succeeded/failed, consecutive failures, scan duration,
   candidate truncation, writes accepted/rejected, model calls, tokens, and
   spend against cap.
4. Record read-API p50/p95/p99, request/error counts by status and route, and
   ingest-lag p50/p95/p99 against the baseline and service SLO.
5. Review new HIGH alerts promptly and adjudicate the complete bounded sample;
   adjudicators remain blind to detector identity where the evaluation method
   requires it.
6. Check for cross-workspace effects. All advisor/model/advisory counters outside
   the stage-0 workspace must remain zero.

At T+24h, produce an interim pass/fail/insufficient row table. At T+48h,
produce the same final table plus the operational metrics. A row without 20
adjudications remains insufficient even if the 48 hours were operationally
clean.

## Stop and rollback

The fastest correctness stop is the workspace control, not schema rollback.
On a stop condition, execute only rollback actions already approved for this
environment, in this order:

1. Disable the workspace `conflicts` control.
2. Disable the workspace `advisor` control. Verify within one configured tick
   plus 30 seconds that no new advisor/model/write work occurs.
3. Set the advisory read-route flag false; verify the route returns its standard
   disabled `501` and other read routes remain healthy.
4. Set the conflicts flag false, then the advisor flag false.
5. Keep the allowlist narrow. Preserve rows and aggregate logs for diagnosis;
   advisories expire through normal retention.

If a stop happens before a conditional rollback action has Khaliq's direct
approval, use the approved workspace kill switch if available, report the
condition immediately, and request the missing action. Do not improvise a flag,
row, credential, migration, index, or deploy change.

Do not roll back migrations during an operational stop. Do not delete control,
claim, or advisory rows. Do not enable server-side DM or create a credential.
Forward repair and a new full 48-hour window are required after diagnosis.

## Exit report

The soak passes only when the full uninterrupted window is operationally clean,
every enabled row meets its applicable bars, the kill-switch proof passed, and
all evidence is attached. The report must explicitly list pass, fail, or
insufficient for every row; show baseline and soak metrics; list every approved
action and its readback; and state that no widening is authorized.

Any proposal to widen beyond `<stage-0-workspace>` is a new packet with a new
deploy/allowlist/control/flag approval set.
