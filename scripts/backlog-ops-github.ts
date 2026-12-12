/**
 * Read-only GitHub gate for .github/workflows/backlog-ops.yml (the 0005 backlog tools against production; contract in
 * src/session-ingest/backlog-ops.ts). The same gates as the guarded schema release and its operators
 * (scripts/schema-release-github.ts): repository id, main ref, the exact live main head, first attempt, the pinned
 * human dispatcher on both actor and triggering_actor, the mode's protected environment (session-schema-production for
 * a dry run, session-backlog-execute for an execute; main only), green push CI and pg-proof at the SHA, and, inside
 * the protected job, the recorded approval for that environment.
 * An execute also binds earlier runs of this workflow at the same SHA: each completed/success, first attempt, by the
 * pinned dispatcher, of the expected mode (read back from its run-name), under 24 h old, holding exactly one
 * unexpired receipt artifact; the drain's backfill under BACKLOG_OPS_FRESH_BACKFILL_MS old and its export created
 * after that backfill. The dormant switch and the inputs are checked first, before any GitHub read. Errors carry
 * fixed codes only.
 *
 * Refresh (drain-execute with FULL): the drain's BACKFILL is then a backfill-refresh-execute (fences and ownership
 * sections only) under BACKLOG_OPS_FRESH_BACKFILL_MS old, and FULL a backfill-execute at the same sha under
 * BACKLOG_OPS_BINDING_MAX_AGE_MS old, created before the refresh; the EXPORT must be created after the refresh (it
 * records the fence views it read), which is stricter than after FULL. The refresh's mode is in its run-name, so its
 * display title never equals a full run's: a refresh can never satisfy a full-run binding, nor a full run a refresh
 * binding. Why that is safe: after the scope's Worker HTTP admission stop no new upload reaches SQL for those orgs,
 * so SQL's revisions, ownership rows and owned lazy slots should not advance, and the full run's revision shards and
 * owner stubs stay valid for its 24 h window; only the fences (deletions and resets) and ownership can still move,
 * and the refresh re-runs exactly those. A control also deletes revision/ownership rows, so one landing between FULL
 * and the refresh makes the fingerprints differ and the drain refuses stale (a new full run is then needed). The credential step proves the rest unchanged before any credential is read
 * (a writer that still moved one of those rows changes it): the two receipts' input fingerprints must be equal
 * (checkRefreshFingerprint, backlog_ops_backfill_stale).
 *
 * Catch-up (backfill-catchup-dry/-execute, and a drain whose BACKFILL with FULL is a backfill-catchup-execute): FULL is
 * a backfill-execute at the same sha under BACKLOG_OPS_BINDING_MAX_AGE_MS old (created before the catch-up execute's
 * DRY too), and the gate computes t = FULL's created_at - BACKLOG_OPS_CATCHUP_MARGIN_MS from this API, never from an
 * input, and writes it as the step output `revisions_since_ms` (the credential step passes it as
 * --revisions-since-ms and checks the bound catch-up receipts recorded the same t). A drain's BACKFILL with FULL may be
 * a refresh or a catch-up (its run-name says which); both obey the refresh's age and order rules.
 *
 * Marker (marker-dry/-execute): BACKFILL is a backfill-catchup-execute under BACKLOG_OPS_FRESH_BACKFILL_MS old, FULL a
 * backfill-execute created before it (t is computed from FULL as for a catch-up), and an execute's DRY a marker-dry
 * created after the catch-up. The gate also writes the catch-up's created_at as the step output `catchup_created_ms`
 * (the tool's deadline and its controls floor).
 *
 * Admission quiet (admission-quiet-dry): binds no run of this workflow, but its stop_deploy_run must be a successful
 * deploy of .github/workflows/deploy-private-ingest-worker.yml (run-name `private-ingest deploy <its head sha>`), on
 * main, dispatched (any attempt) by a pinned dispatcher, under BACKLOG_OPS_BINDING_MAX_AGE_MS old, with exactly one
 * unexpired live-readback artifact (the workflow downloads it). The gate writes that run's created_at, updated_at and
 * head sha as the step outputs `stop_run_created_ms`, `stop_run_updated_ms` and `stop_run_sha`, the window the
 * credential step checks the readback's createdOn (stop_at) against; none of them is ever an input. It also refuses
 * when a later deploy of that workflow succeeded or is still running (backlog_ops_stop_later_deploy; admission-stop.ts).
 *
 * Marker live stop (marker-execute; src/session-ingest/backlog-ops.ts header, "Marker"): its stop_deploy_run is checked
 * exactly as admission-quiet-dry's, with the same three step outputs, and its quiet_run must be a successful
 * admission-quiet-dry of this workflow (run-name `backlog ops admission-quiet-dry <sha>`) at this sha, on main,
 * dispatched, first attempt, by a pinned dispatcher who is also this run's, created after the stop run and under
 * BACKLOG_OPS_BINDING_MAX_AGE_MS old, with exactly one unexpired receipt artifact (backlog_ops_gate_quiet_run /
 * backlog_ops_gate_quiet_artifact). The credential step checks that receipt's content and age, and the live stop.
 */
import { appendFileSync } from "node:fs";
import { requireNoLaterStopDeploy } from "../src/session-ingest/admission-stop.ts";
import { PRIVATE_INGEST_RELEASE } from "../src/session-ingest/private-ingest-release.ts";
import { SCHEMA_RELEASE as S } from "../src/hoopdb/schema-release-contract.ts";
import {
  BACKLOG_OPS_BINDING_MAX_AGE_MS,
  BACKLOG_OPS_CATCHUP_MARGIN_MS,
  BACKLOG_OPS_EXECUTE_ENABLED,
  BACKLOG_OPS_FRESH_BACKFILL_MS,
  BACKLOG_OPS_RECEIPT_ARTIFACT,
  BACKLOG_OPS_STOP_READBACK_ARTIFACT,
  BACKLOG_OPS_STOP_WORKFLOW,
  BACKLOG_OPS_WORKFLOW,
  backlogOpsBindings,
  backlogOpsDispatch,
  backlogOpsEnvironment,
  backlogOpsRunName,
  backlogOpsStopRunName,
  bindsStopDeploy,
  isCatchup,
  isMarker,
  isEmptyLedgerMarker,
  refuseBacklogOps as refuse,
} from "../src/session-ingest/backlog-ops.ts";
import {
  githubGet,
  isPinnedOrAutomationDispatcher,
  isSameDispatcher,
  requireGreenPushRuns,
  requireHumanApproval,
  requireProtectedEnvironment,
  type Get,
} from "./schema-release-github.ts";

type Obj = Record<string, any>;

export async function backlogOpsGithubGate(
  env: Record<string, string | undefined>,
  get: Get,
  approved = false,
  options: { enabled?: boolean; now?: number } = {},
) {
  const input = backlogOpsDispatch(env, options.enabled ?? BACKLOG_OPS_EXECUTE_ENABLED);
  const now = options.now ?? Date.now();
  if (env.GITHUB_REPOSITORY !== S.repository || env.GITHUB_REPOSITORY_ID !== PRIVATE_INGEST_RELEASE.repositoryId ||
      env.GITHUB_EVENT_NAME !== "workflow_dispatch" || env.GITHUB_REF !== "refs/heads/main" ||
      env.GITHUB_SHA !== input.sha || env.GITHUB_RUN_ATTEMPT !== "1" ||
      !/^[1-9][0-9]*$/u.test(env.GITHUB_RUN_ID ?? ""))
    refuse("backlog_ops_gate_context");
  const base = `/repos/${S.repository}`;
  if ((await get(base + "/git/ref/heads/main")).object?.sha !== input.sha) refuse("backlog_ops_gate_main_moved");
  const run = await get(base + "/actions/runs/" + env.GITHUB_RUN_ID);
  if (run.head_sha !== input.sha || run.event !== "workflow_dispatch" || run.head_branch !== "main" ||
      run.path !== BACKLOG_OPS_WORKFLOW || run.run_attempt !== 1 || !isPinnedOrAutomationDispatcher(run) ||
      run.display_title !== backlogOpsRunName(input.mode, input.sha))
    refuse("backlog_ops_gate_run");
  // Dry modes: the schema release environment. Executes: their own environment, which alone the write role trusts.
  const environment = backlogOpsEnvironment(input.mode);
  const gate = await requireProtectedEnvironment(get, base, environment, true, {
    environment: "backlog_ops_gate_environment",
    branch: "backlog_ops_gate_environment_branch",
  });
  await requireGreenPushRuns(get, base, input.sha, { runs: "backlog_ops_gate_ci", jobs: "backlog_ops_gate_ci_jobs" });
  const created: Record<string, number> = {};
  for (const b of backlogOpsBindings(input)) {
    const bound = await get(base + "/actions/runs/" + b.run);
    const at = Date.parse(bound.created_at);
    // The drain's BACKFILL and the marker's catch-up: fresh (the marker precedes a drain that must bind the same catch-up).
    const maxAge = b.kind === "backfill" && (input.mode === "drain-execute" || isMarker(input.mode)) ? BACKLOG_OPS_FRESH_BACKFILL_MS : BACKLOG_OPS_BINDING_MAX_AGE_MS;
    if (String(bound.id) !== b.run || String(bound.id) === env.GITHUB_RUN_ID || bound.path !== BACKLOG_OPS_WORKFLOW ||
        bound.head_sha !== input.sha || bound.head_branch !== "main" || bound.event !== "workflow_dispatch" ||
        bound.run_attempt !== 1 || bound.status !== "completed" || bound.conclusion !== "success" ||
        !isPinnedOrAutomationDispatcher(bound) || !isSameDispatcher(run, bound) ||
        (bound.display_title !== backlogOpsRunName(b.mode, input.sha) && (b.altMode === undefined || bound.display_title !== backlogOpsRunName(b.altMode, input.sha))) ||
        !Number.isFinite(at) || at > now || now - at >= maxAge)
      refuse(`backlog_ops_gate_${b.kind}_run`);
    const artifacts = await get(base + "/actions/runs/" + b.run + "/artifacts?per_page=100");
    const named = (artifacts.artifacts ?? []).filter((a: Obj) => a.name === BACKLOG_OPS_RECEIPT_ARTIFACT);
    if (artifacts.total_count !== artifacts.artifacts?.length || named.length !== 1 || named[0].expired !== false)
      refuse(`backlog_ops_gate_${b.kind}_artifact`);
    created[b.kind] = at;
  }
  // The drain's export ran after its backfill (the export reads the fences the backfill wrote).
  if (input.mode === "drain-execute" && !(created.export! > created.backfill!)) refuse("backlog_ops_gate_order");
  // With FULL, the refresh refreshes it: FULL was created first.
  if (input.mode === "drain-execute" && input.fullBackfillRun !== null && !(created.full! < created.backfill!))
    refuse("backlog_ops_gate_full_order");
  // A catch-up execute's FULL came before its DRY (which bound the same FULL: the credential step checks its t).
  if (input.mode === "backfill-catchup-execute" && !(created.full! < created.dry!)) refuse("backlog_ops_gate_full_order");
  // The marker: FULL before its catch-up (which followed it: the credential step checks the catch-up's t), and an
  // execute's DRY after that catch-up, so the dry looked at the org after the stop and the catch-up.
  const markerBackfill = isMarker(input.mode) && !isEmptyLedgerMarker(input);
  if (markerBackfill && !(created.full! < created.backfill!)) refuse("backlog_ops_gate_full_order");
  if (input.mode === "marker-execute" && markerBackfill && !(created.backfill! < created.dry!)) refuse("backlog_ops_gate_order");
  // t: FULL's created_at minus the margin, from this API only. Every run binding FULL gets it (a drain's BACKFILL may be
  // a catch-up; the credential step uses it only then).
  let revisionsSinceMs: number | null = null;
  if (input.fullBackfillRun !== null) {
    revisionsSinceMs = created.full! - BACKLOG_OPS_CATCHUP_MARGIN_MS;
    if (!Number.isSafeInteger(revisionsSinceMs) || revisionsSinceMs < 1) refuse("backlog_ops_gate_full_run");
  } else if (isCatchup(input.mode)) refuse("backlog_ops_full_backfill_run");
  if (approved)
    await requireHumanApproval(get, base, env.GITHUB_RUN_ID!, environment, gate, true, {
      approval: "backlog_ops_gate_human_approval",
      rejected: "backlog_ops_gate_human_rejected",
      dispatch: "backlog_ops_gate_human_dispatch",
    });
  // The marker's catch-up created_at (its deadline and its controls floor), from this API only.
  const catchupCreatedMs = markerBackfill ? created.backfill! : null;
  // admission-quiet-dry and marker-execute: the stop deploy's window, from this API only.
  const stop = bindsStopDeploy(input.mode) ? await stopDeployWindow(get, base, input.stopDeployRun ?? "", now, input.mode === "marker-execute") : null;
  // marker-execute: its quiet observation, after that stop.
  if (input.mode === "marker-execute") await quietRunCheck(get, base, run, input.quietRun ?? "", input.sha, env.GITHUB_RUN_ID!, stop!.createdMs, now);
  return { ...input, environment, revisionsSinceMs, catchupCreatedMs, stop };
}

/**
 * The stop deploy (header, "Admission quiet"): its lifetime (created_at, updated_at) and head sha, or
 * backlog_ops_gate_stop_run / backlog_ops_gate_stop_artifact.
 */
async function stopDeployWindow(get: Get, base: string, runId: string, now: number, anyAttempt = false) {
  const stop = await get(base + "/actions/runs/" + runId);
  const created = Date.parse(stop.created_at), updated = Date.parse(stop.updated_at);
  if (String(stop.id) !== runId || stop.path !== BACKLOG_OPS_STOP_WORKFLOW || stop.head_branch !== "main" ||
      stop.event !== "workflow_dispatch" || stop.status !== "completed" || stop.conclusion !== "success" ||
      typeof stop.head_sha !== "string" || !/^[0-9a-f]{40}$/u.test(stop.head_sha) ||
      stop.display_title !== backlogOpsStopRunName(stop.head_sha) || !isPinnedOrAutomationDispatcher(stop) ||
      !Number.isSafeInteger(created) || !Number.isSafeInteger(updated) || !(created < updated) || updated > now ||
      now - created >= BACKLOG_OPS_BINDING_MAX_AGE_MS)
    refuse("backlog_ops_gate_stop_run");
  const artifacts = await get(base + "/actions/runs/" + runId + "/artifacts?per_page=100");
  const named = (artifacts.artifacts ?? []).filter((a: Obj) => a.name === BACKLOG_OPS_STOP_READBACK_ARTIFACT);
  if (artifacts.total_count !== artifacts.artifacts?.length || named.length !== 1 || named[0].expired !== false)
    refuse("backlog_ops_gate_stop_artifact");
  // Still the latest deploy (the credential step re-checks this, and the live Worker, before and after the reads).
  // marker-execute: any later deploy attempt refuses, failed or cancelled included (admission-stop.ts).
  await requireNoLaterStopDeploy(get, S.repository, runId, created, anyAttempt);
  return { createdMs: created, updatedMs: updated, sha: stop.head_sha as string };
}

/**
 * marker-execute's quiet_run (header, "Marker live stop"): a successful admission-quiet-dry of this workflow at this sha
 * by this run's pinned dispatcher, created after the stop run, fresh, with one receipt; or backlog_ops_gate_quiet_run /
 * backlog_ops_gate_quiet_artifact.
 */
async function quietRunCheck(get: Get, base: string, run: Obj, runId: string, sha: string, selfId: string, stopCreatedMs: number, now: number) {
  if (!/^[1-9][0-9]{0,19}$/u.test(runId)) refuse("backlog_ops_gate_quiet_run");
  const quiet = await get(base + "/actions/runs/" + runId);
  const at = Date.parse(quiet.created_at);
  if (String(quiet.id) !== runId || String(quiet.id) === selfId || quiet.path !== BACKLOG_OPS_WORKFLOW || quiet.head_sha !== sha ||
      quiet.head_branch !== "main" || quiet.event !== "workflow_dispatch" || quiet.run_attempt !== 1 || quiet.status !== "completed" ||
      quiet.conclusion !== "success" || !isPinnedOrAutomationDispatcher(quiet) || !isSameDispatcher(run, quiet) ||
      quiet.display_title !== backlogOpsRunName("admission-quiet-dry", sha) || !Number.isSafeInteger(at) || !(at > stopCreatedMs) ||
      at > now || now - at >= BACKLOG_OPS_BINDING_MAX_AGE_MS)
    refuse("backlog_ops_gate_quiet_run");
  const artifacts = await get(base + "/actions/runs/" + runId + "/artifacts?per_page=100");
  const named = (artifacts.artifacts ?? []).filter((a: Obj) => a.name === BACKLOG_OPS_RECEIPT_ARTIFACT);
  if (artifacts.total_count !== artifacts.artifacts?.length || named.length !== 1 || named[0].expired !== false)
    refuse("backlog_ops_gate_quiet_artifact");
}

if (import.meta.main)
  backlogOpsGithubGate(process.env, githubGet(), process.argv.includes("--approved"))
    .then((r) => {
      console.log("backlog_ops_github_gate_ok");
      // The protected environment the operate job must run in, derived from the mode (never an input).
      if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `environment=${r.environment}\n` +
        // The catch-up's t (an epoch ms computed from FULL's created_at), for the credential step; never an input.
        (r.revisionsSinceMs !== null ? `revisions_since_ms=${r.revisionsSinceMs}\n` : "") +
        // The marker's catch-up created_at, for the credential step; never an input.
        (r.catchupCreatedMs !== null ? `catchup_created_ms=${r.catchupCreatedMs}\n` : "") +
        // The stop deploy's window and commit (admission-quiet-dry, marker-execute), for the credential step; never inputs.
        (r.stop !== null ? `stop_run_created_ms=${r.stop.createdMs}\nstop_run_updated_ms=${r.stop.updatedMs}\nstop_run_sha=${r.stop.sha}\n` : ""));
    })
    .catch((error) => {
      const code = (error as { code?: unknown })?.code;
      console.error("backlog_ops_github_gate_refused " +
        (typeof code === "string" && /^[a-z0-9_]{1,64}$/u.test(code) ? code : "failed"));
      process.exitCode = 1;
    });
