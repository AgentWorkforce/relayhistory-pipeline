/**
 * The one credential-scoped step of .github/workflows/backlog-ops.yml (contract: src/session-ingest/backlog-ops.ts).
 *
 * Before reading any credential it re-parses the dispatch (dormant switch, typed bindings), checks the checkout is
 * the dispatched commit, checks the protected target variables (bucket, region, KMS key, the two role ARNs) and
 * checks every bound run's downloaded receipt (backfill complete; export failed = fence_late = orgs.incomplete = 0).
 * Only then does it exchange the job's GitHub OIDC token for a role session (the read-only role for a dry run, the
 * writer role for an execute; STS AssumeRoleWithWebIdentity, nothing on disk) and run the tool as a child with fixed
 * argv and an allowlisted environment: the AWS session in the child's environment (the tools read AWS_* only from
 * there), the database URL only on the child's stdin pipe as {"dbUrl": ...} (backfill and export; the drain gets no
 * database), never argv, a file or a log. The owner URL is the environment's SUPABASE_MIGRATION_OWNER_URL, checked
 * against the pinned release connection (releaseConnection) and handed to the tool in one normal form
 * (sslmode=verify-full; ownerClientConfig pins TLS to the Supabase CA itself and never forwards channel_binding).
 *
 * presence-dry (dry only) also reads the dry environment's secret SESSION_PRESENCE_SESSION (backlogOpsPresenceSession:
 * one lowercase UUID or [A-Za-z0-9_-]{8,128} token, refused with fixed codes otherwise) and hands it to the tool only
 * in the same stdin payload, {"dbUrl": ..., "session": ...}. The value is never printed, masked by an echoed command,
 * put in argv or written to the receipt; every other mode refuses a non-empty value.
 *
 * A catch-up (backfill-catchup-*, or a drain's BACKFILL that is one) also reads BACKLOG_OPS_REVISIONS_SINCE_MS, the
 * gate's step output t (FULL's created_at minus the margin; backlogOpsRevisionsSince), passes it as
 * --revisions-since-ms, and refuses unless every bound catch-up receipt recorded the same t (it bound the same FULL).
 *
 * Every S3 tool child (not presence-dry or admission-quiet-dry, which read no S3) also gets INGEST_LEDGER_HOME_GUARD=on,
 * always (the export never reads the marker, so it has no effect there); the backfill and the drain also get INGEST_LEDGER_BUCKET /
 * INGEST_LEDGER_REGION from the protected variables BACKLOG_OPS_LEDGER_BUCKET / BACKLOG_OPS_LEDGER_REGION when set
 * (backlogOpsLedgerEnv; docs/ledger-relocation.md): a relocated ledger is written in its own bucket, and a run without
 * those variables refuses (ledger_home_moved) rather than writing the Locker bucket's stale copy. The receipt records
 * the ledger target as a hash (backlogOpsLedgerId, never the name), and a backfill or drain execute refuses unless the
 * backfill / drain runs it binds recorded the same one (backlog_ops_bound_<kind>_ledger).
 *
 * Path B (backlogOpsNoHeadParity; default off): the export modes read the secret BACKLOG_OPS_NO_HEAD_PARITY_ORGS and the
 * variable BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS; the list reaches the export only in its stdin payload
 * ({"dbUrl": ..., "noHeadParityOrgs": [...]}, each org also masked), the age as --no-head-parity-max-age. The receipt
 * records their hash (`no_head_parity`, only when set). Before any credential, an export-execute refuses unless its DRY
 * recorded the same hash, and a drain-execute unless its EXPORT recorded the hash of its own environment's values
 * (refusal only: the drain tool gets neither value and is unchanged).
 *
 * admission-quiet-dry (dry only) also reads the stop deploy's window, the gate's step outputs
 * BACKLOG_OPS_STOP_RUN_CREATED_MS / _UPDATED_MS / _SHA (backlogOpsStopWindow; never inputs), and the stop deploy's live
 * readback the workflow downloaded to $RUNNER_TEMP/backlog-ops-bound/stop, and derives stop_at from the readback's
 * createdOn inside that window (backlogOpsStopAtFromReadback), before any credential. stop_at reaches the tool as
 * --stop-at-ms; the tool gets only {"dbUrl": ...} on stdin and the dry role's session (it LISTs the admission inbox),
 * no ledger guard. Right before the tool starts and again after it exits (after its last read), this step proves the stop
 * in force (admission-stop.ts): the live Worker read with BACKLOG_OPS_CLOUDFLARE_READ_TOKEN is still the readback's
 * deployment and version and stops every scoped org, and GITHUB_TOKEN's API shows no later deploy. A failure before
 * refuses the run; a failure after is bound into the receipt (stop_in_force false, exit 1). Neither token reaches the
 * tool.
 *
 * marker-execute (both variants) binds the same stop (backlog-ops.ts header, "Marker"): before any credential it derives
 * the stop from the downloaded readback as above and verifies the bound admission-quiet-dry receipt the workflow
 * downloaded to $RUNNER_TEMP/backlog-ops-bound/quiet (backlogOpsMarkerQuiet: missing or unparseable refuses). After the
 * role session, immediately before spawning the marker tool, it proves the stop in force and the live fence mirror
 * "on" (backlogOpsStopInForce), then re-checks the quiet receipt's age with a fresh clock; any failure refuses with no
 * write. After the tool exits it re-runs the live checks; a failure is bound into the receipt (stop_in_force false,
 * stop_refused, reconcile_required, the tool's summary unchanged, exit 1).
 *
 * The child's single stdout summary line becomes a counts-only receipt (any non-code string refuses it), written to
 * $RUNNER_TEMP/backlog-ops-out and echoed to the log. The step's exit code is the tool's.
 */
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { releaseConnection, SCHEMA_RELEASE } from "../src/hoopdb/schema-release-contract.ts";
import { checkLiveMirror, checkLiveStop, readLiveStop, requireNoLaterStopDeploy, type Get } from "../src/session-ingest/admission-stop.ts";
import { githubGet } from "./schema-release-github.ts";
import { createS3Store, type ObjectStore } from "../src/shared/vendor.ts";
import { ADMISSION_QUIET_KEY_ROOT } from "../src/session-ingest/admission-quiet.ts";
import { checkMarkerStopHeld, markerStopBoundary, readMarkerForStop, type LiveMarkerStop, type MarkerRead } from "../src/session-ingest/marker-stop.ts";
import { checkDeployAttemptsUnchanged, markerQuietStopAt, readDeployAttempts, type DeployRuns } from "../src/session-ingest/marker-stop-runs.ts";
import {
  BACKLOG_OPS_FINGERPRINT_FIELDS,
  BACKLOG_OPS_RECEIPT_FILE,
  BACKLOG_OPS_SESSION_SECONDS,
  backlogOpsBindings,
  backlogOpsDispatch,
  BACKLOG_OPS_LEDGER_TOOLS,
  BACKLOG_OPS_NO_HEAD_PARITY_NONE,
  backlogOpsNoHeadParity,
  backlogOpsLedgerEnv,
  backlogOpsLedgerId,
  backlogOpsLedgerTarget,
  backlogOpsPresenceSession,
  backlogOpsCatchupCreated,
  backlogOpsRearm,
  backlogOpsReceipt,
  backlogOpsRevisionsSince,
  backlogOpsRole,
  backlogOpsScope,
  backlogOpsSessionName,
  backlogOpsStopAtFromReadback,
  backlogOpsStopWindow,
  backlogOpsCloudflareToken,
  backlogOpsWithStopInForce,
  type BacklogOpsStop,
  backlogOpsTarget,
  BACKLOG_OPS_STOP_READBACK_FILE,
  backlogOpsToolArgs,
  checkBoundReceipt,
  checkMarkerQuietReceipt,
  checkRefreshFingerprint,
  checkStsExpiration,
  bindsStopDeploy,
  isAdmissionQuiet,
  isMarkerQuiet,
  backlogOpsWithMarkerStop,
  isCatchup,
  isMarker,
  isEmptyLedgerMarker,
  parseStsCredentials,
  toolOf,
  refuseBacklogOps as refuse,
  type BacklogOpsDispatch,
} from "../src/session-ingest/backlog-ops.ts";

const ROOT = fileURLToPath(new URL("..", import.meta.url));
/** The only parent variables a child inherits (plus the AWS session the parent adds). */
export const BACKLOG_OPS_CHILD_ENV = ["PATH", "HOME", "LANG", "TMPDIR"] as const;
const STDOUT_LIMIT = 1024 * 1024;

export function backlogOpsPaths(env: Record<string, string | undefined>) {
  const temp = env.RUNNER_TEMP ?? "";
  if (!temp.startsWith("/")) refuse("backlog_ops_runner_temp");
  return {
    bound: (kind: string) => join(temp, "backlog-ops-bound", kind, BACKLOG_OPS_RECEIPT_FILE),
    receipt: join(temp, "backlog-ops-out", BACKLOG_OPS_RECEIPT_FILE),
    /**
     * admission-quiet-dry and marker-execute: the stop deploy's live readback, downloaded by the workflow (never a
     * receipt of this workflow).
     */
    stopReadback: join(temp, "backlog-ops-bound", "stop", BACKLOG_OPS_STOP_READBACK_FILE),
    /** marker-execute: the bound admission-quiet-dry run's receipt. */
    quiet: join(temp, "backlog-ops-bound", "quiet", BACKLOG_OPS_RECEIPT_FILE),
  };
}

/** The tool's database URL: the pinned release login, re-encoded with only sslmode=verify-full. */
export function toolDbUrl(ownerUrl: string | undefined): string {
  const c = releaseConnection(ownerUrl);
  return `postgresql://${encodeURIComponent(c.user)}:${encodeURIComponent(c.password)}@${c.host}:${c.port}/${encodeURIComponent(c.database)}?sslmode=verify-full`;
}

/** Spawn spec: fixed argv, allowlisted env plus the AWS session, the URL only in the stdin payload. */
export function backlogOpsChildSpawn(
  env: Record<string, string | undefined>,
  d: BacklogOpsDispatch,
  aws: { accessKeyId: string; secretAccessKey: string; sessionToken: string },
  dbUrl: string | null,
  session: string | null = null,
  marker: MarkerStdin | null = null,
  stopAtMs: number | null = null,
) {
  const since = isCatchup(d.mode) ? backlogOpsRevisionsSince(env, d) : null;
  const scope = backlogOpsScope(env);
  // Path B: the export's only (the drain's binding of it is in checkBoundReceipts).
  const nhp = backlogOpsNoHeadParity(env, d, scope), exportNhp = toolOf(d.mode) === "export" ? nhp : null;
  const catchupCreated = isMarker(d.mode) ? backlogOpsCatchupCreated(env, d, backlogOpsRevisionsSince(env, d)) : null;
  const t = backlogOpsTarget(env), spec = backlogOpsToolArgs(d, t, scope, since, exportNhp, catchupCreated, stopAtMs);
  // The marker's evidence reaches the marker tool, and only it, beside the URL on stdin.
  if (isMarker(d.mode) !== (marker !== null)) refuse("backlog_ops_marker_binding");
  if (spec.needsDb !== (dbUrl !== null)) refuse("backlog_ops_db_binding");
  // The session reaches the presence tool, and only it, beside the URL on stdin.
  if ((d.mode === "presence-dry") !== (session !== null) || (session !== null && dbUrl === null)) refuse("backlog_ops_session_binding");
  const childEnv: Record<string, string> = {};
  for (const key of BACKLOG_OPS_CHILD_ENV) if (typeof env[key] === "string") childEnv[key] = env[key]!;
  // INGEST_LEDGER_HOME_GUARD=on for every S3 tool, and the ledger bucket for the ledger tools (backlogOpsLedgerEnv):
  // set here, not inherited, so neither the workflow file nor the allowlist can drop the guard.
  Object.assign(childEnv, backlogOpsLedgerEnv(d, backlogOpsLedgerTarget(env, t)));
  childEnv.AWS_ACCESS_KEY_ID = aws.accessKeyId;
  childEnv.AWS_SECRET_ACCESS_KEY = aws.secretAccessKey;
  childEnv.AWS_SESSION_TOKEN = aws.sessionToken;
  return {
    command: process.execPath,
    args: [join(ROOT, spec.script), ...spec.args],
    env: childEnv,
    input: dbUrl === null ? null
      : JSON.stringify(session !== null ? { dbUrl, session } : exportNhp !== null ? { dbUrl, noHeadParityOrgs: exportNhp.orgs }
        : marker !== null ? { dbUrl, marker } : { dbUrl }) + "\n",
  };
}

/**
 * Every bound run's receipt, from the artifacts the workflow downloaded, before any credential: same org scope, the
 * binding's mode (a refresh or a catch-up only where the binding is one). With FULL, the drain's refresh must carry
 * FULL's input fingerprint (checkRefreshFingerprint, backlog_ops_backfill_stale); a catch-up (the drain's BACKFILL, or
 * a catch-up execute's DRY) must have recorded the gate's t (`revisionsSinceMs`), so it bound the same FULL.
 */
export function checkBoundReceipts(env: Record<string, string | undefined>, d: BacklogOpsDispatch, read = (p: string) => readFileSync(p, "utf8"),
  revisionsSinceMs: number | null = backlogOpsRevisionsSince(env, d)) {
  const paths = backlogOpsPaths(env), scopeFull = backlogOpsScope(env), scope = scopeFull.id;
  // Path B's id from this run's environment: an export-execute's DRY and a drain-execute's EXPORT must have recorded it.
  const nhpId = backlogOpsNoHeadParity(env, d, scopeFull)?.id ?? BACKLOG_OPS_NO_HEAD_PARITY_NONE;
  // The ledger target this run's tool gets (read only when a binding needs it): a backfill or drain must have it equal
  // to the backfill / drain runs it binds (its dry run, the drain's BACKFILL and FULL).
  const ledgerTool = BACKLOG_OPS_LEDGER_TOOLS.includes(toolOf(d.mode));
  let ledgerId: string | undefined;
  // (Only the Locker bucket's name is needed here; backlogOpsRun validates the whole target before this runs.)
  const ledger = () => (ledgerId ??= backlogOpsLedgerId(d, backlogOpsLedgerTarget(env, { bucket: env.BACKLOG_OPS_BUCKET ?? "" })));
  const raws: Partial<Record<string, string>> = {};
  const modes: Partial<Record<string, string>> = {};
  for (const b of backlogOpsBindings(d)) {
    const path = paths.bound(b.kind);
    let raw: string;
    try { raw = read(path); } catch { return refuse(`backlog_ops_bound_${b.kind}_missing`); }
    // The drain's BACKFILL and FULL, and a catch-up's FULL: exactly the run's scope (never an unscoped run standing in).
    // The marker's BACKFILL (its catch-up) and FULL: exactly its scope too.
    const exact = (d.mode === "drain-execute" && (b.kind === "backfill" || b.kind === "full")) || (isCatchup(d.mode) && b.kind === "full") ||
      (isMarker(d.mode) && (b.kind === "backfill" || b.kind === "full"));
    // The drain's BACKFILL with FULL: a refresh or a catch-up, whichever the receipt says (the gate checked its run-name).
    let mode = b.mode;
    if (b.altMode !== undefined) {
      try { if (JSON.parse(raw)?.mode === b.altMode) mode = b.altMode; } catch { /* checkBoundReceipt refuses it */ }
    }
    const bindsLedger = ledgerTool && BACKLOG_OPS_LEDGER_TOOLS.includes(toolOf(mode));
    const bindsNhp = (d.mode === "export-execute" && b.kind === "dry") || (d.mode === "drain-execute" && b.kind === "export");
    // A marker-execute's DRY proves the same org scope and binds the catch-up and FULL when supplied.
    const markerDry = d.mode === "marker-execute" && b.kind === "dry";
    const bindsPair = markerDry && !isEmptyLedgerMarker(d);
    // A drain-execute's DRY: it must have recorded the same rematerialize setting.
    const bindsRemat = d.mode === "drain-execute" && b.kind === "dry";
    checkBoundReceipt(raw, { mode, sha: d.sha, run: b.run, scope, kind: b.kind, exact, ...(bindsLedger ? { ledger: ledger() } : {}),
      ...(bindsNhp ? { noHeadParity: nhpId } : {}),
      ...(markerDry ? { markerScopeSize: scopeFull.orgs?.length ?? 0 } : {}),
      ...(bindsPair ? { boundRuns: { backfill: d.backfillRun!, full: d.fullBackfillRun! } } : {}),
      ...(bindsRemat ? { rematerialize: d.rematerialize === true } : {}) });
    if (isCatchup(mode) && (revisionsSinceMs === null || JSON.parse(raw).summary.revisions_since_ms !== revisionsSinceMs))
      refuse(`backlog_ops_bound_${b.kind}_since`);
    raws[b.kind] = raw;
    modes[b.kind] = mode;
  }
  if (d.mode === "drain-execute" && d.fullBackfillRun !== null) {
    if (raws.full === undefined || raws.backfill === undefined) refuse("backlog_ops_bound_full_missing");
    // A catch-up's fingerprint differs from FULL's by design (the org uploaded during FULL); it re-read what changed.
    if (modes.backfill !== "backfill-catchup-execute") checkRefreshFingerprint(raws.full, raws.backfill);
  }
}

/** What the marker tool gets on stdin beside the URL (fence-authority-marker.ts MarkerEvidence, less catchupCreatedMs). */
export interface MarkerStdin {
  fingerprint?: Record<string, number>;
  /** The FULL's and catch-up's revision merges, for the buffered path only. */
  revisionsWritten?: number;
  rearm: { bucket: string; ledgerBucket: string | null; namespace: string; cronJobName: string; imageDigests: string[]; maxAgeMs: number };
}

/**
 * The marker's stdin evidence, before any credential: the bound catch-up receipt's fingerprint (every field a
 * non-negative safe integer, else backlog_ops_bound_backfill_fingerprint), the revision entries it and the FULL merged
 * (`revisions.merged`, each a non-negative safe integer, else backlog_ops_bound_backfill_population), the sweeper
 * expectation (backlogOpsRearm), and the ATTEST clause's scope id equal to the run's (backlog_ops_marker_attest_scope).
 * Called after checkBoundReceipts accepted the receipts. Null for every other mode.
 */
export function backlogOpsMarkerStdin(env: Record<string, string | undefined>, d: BacklogOpsDispatch, read = (p: string) => readFileSync(p, "utf8")): MarkerStdin | null {
  const rearm = backlogOpsRearm(env, d);
  if (!isMarker(d.mode)) return null;
  const scope = backlogOpsScope(env);
  if (d.mode === "marker-execute" && d.attestScope !== scope.id) refuse("backlog_ops_marker_attest_scope");
  const t = backlogOpsTarget(env), ledger = backlogOpsLedgerTarget(env, t);
  const sweeper = { bucket: t.bucket, ledgerBucket: ledger?.bucket ?? null, namespace: rearm!.namespace, cronJobName: rearm!.cronJobName,
    imageDigests: rearm!.imageDigests, maxAgeMs: rearm!.maxAgeMs };
  if (isEmptyLedgerMarker(d)) return { rearm: sweeper };
  let s: Record<string, any> | undefined;
  try { s = JSON.parse(read(backlogOpsPaths(env).bound("backfill")))?.summary; } catch { s = undefined; }
  const f = s?.fingerprint;
  const n = (v: unknown) => typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
  if (!f || typeof f !== "object" || !BACKLOG_OPS_FINGERPRINT_FIELDS.every((k) => n(f[k]))) refuse("backlog_ops_bound_backfill_fingerprint");
  let full: Record<string, any> | undefined;
  try { full = JSON.parse(read(backlogOpsPaths(env).bound("full")))?.summary; } catch { full = undefined; }
  const merged = [s!.revisions?.merged, full?.revisions?.merged];
  if (!merged.every(n)) refuse("backlog_ops_bound_backfill_population");
  return {
    fingerprint: Object.fromEntries(BACKLOG_OPS_FINGERPRINT_FIELDS.map((k) => [k, f[k] as number])),
    revisionsWritten: (merged as number[]).reduce((a, b) => a + b, 0),
    rearm: sweeper,
  };
}

/**
 * admission-quiet-dry's (and marker-execute's) stop, before any credential: the gate's window (backlogOpsStopWindow) and the downloaded
 * readback (backlogOpsStopAtFromReadback; missing refuses backlog_ops_stop_readback). Null for every other mode, which
 * must see no window variable.
 */
export function backlogOpsStopAt(env: Record<string, string | undefined>, d: BacklogOpsDispatch, read = (p: string) => readFileSync(p, "utf8"),
  now = Date.now()): (BacklogOpsStop & { stopRunCreatedMs: number }) | null {
  const w = backlogOpsStopWindow(env, d, now);
  if (w === null) return null;
  let raw: string;
  try { raw = read(backlogOpsPaths(env).stopReadback); } catch { return refuse("backlog_ops_stop_readback"); }
  return { ...backlogOpsStopAtFromReadback(raw, w, now), stopRunCreatedMs: w.createdMs };
}

/**
 * marker-execute's bound quiet observation, before any credential: its downloaded receipt (missing or unreadable
 * refuses backlog_ops_bound_quiet_missing) checked against this run's sha, quiet run, scope, stop deploy and the stop
 * readback's stop_at, and fresh at `now` (checkMarkerQuietReceipt). Null for every other mode. Returns the raw receipt
 * and the expectation, so the caller re-checks the age right before the spawn.
 */
export interface MarkerQuiet { raw: string; expect: Parameters<typeof checkMarkerQuietReceipt>[1] }
export function backlogOpsMarkerQuiet(env: Record<string, string | undefined>, d: BacklogOpsDispatch, stop: BacklogOpsStop | null,
  read = (p: string) => readFileSync(p, "utf8"), now = Date.now()): MarkerQuiet | null {
  if (d.mode !== "marker-execute") return null;
  if (stop === null || d.quietRun === undefined || d.stopDeployRun === undefined) return refuse("backlog_ops_bound_quiet_receipt");
  const scope = backlogOpsScope(env);
  let raw: string;
  try { raw = read(backlogOpsPaths(env).quiet); } catch { return refuse("backlog_ops_bound_quiet_missing"); }
  const expect = { sha: d.sha, run: d.quietRun, scope: scope.id, scopeSize: scope.orgs?.length ?? 0, stopDeployRun: d.stopDeployRun, stopAtMs: stop.stopAtMs };
  checkMarkerQuietReceipt(raw, expect, now);
  return { raw, expect };
}

/** The stop check's GitHub reads (the job's read-only token, given to this step for admission-quiet-dry and marker-execute only). */
function stopGithub(token: string | undefined): Get {
  if (!token) refuse("backlog_ops_stop_github_token");
  const get = githubGet(token);
  return async (path) => { try { return await get(path); } catch { return refuse("backlog_ops_stop_github"); } };
}

/**
 * The stop in force (admission-stop.ts): the live Worker is still the readback's deployment and version and stops
 * every scoped org, for marker-execute its fence mirror is "on" (backlog_ops_stop_mirror), and no later
 * deploy-private-ingest-worker deploy exists. Throws a fixed code.
 */
export async function backlogOpsStopInForce(d: BacklogOpsDispatch, stop: BacklogOpsStop & { stopRunCreatedMs: number }, orgs: readonly string[],
  token: string, io: { cloudflare: typeof fetch; github: Get }): Promise<void> {
  const live = await readLiveStop(token, io.cloudflare);
  checkLiveStop(live, stop, orgs);
  if (d.mode === "marker-execute") checkLiveMirror(live);
  await requireNoLaterStopDeploy(io.github, SCHEMA_RELEASE.repository, d.stopDeployRun!, stop.stopRunCreatedMs, d.mode === "marker-execute");
}

/**
 * admission-quiet-marker-dry's stop evidence at one end of the observation (marker-stop.ts, marker-stop-runs.ts): the live
 * Worker, every scoped org's marker (as the Worker reads it, from the Worker's own key root), and the complete deploy
 * workflow history. Read-only. A store error other than not-found refuses (403, AccessDenied, KMS: never "absent").
 */
export interface MarkerStopSnapshot { live: LiveMarkerStop; markers: Map<string, MarkerRead>; runs: DeployRuns }
export async function readMarkerStopSnapshot(orgs: readonly string[], token: string, store: ObjectStore,
  io: { cloudflare: typeof fetch; github: Get }): Promise<MarkerStopSnapshot> {
  const live = await readLiveStop(token, io.cloudflare);
  const markers = new Map<string, MarkerRead>();
  for (const org of orgs) markers.set(org, await readMarkerForStop(store, ADMISSION_QUIET_KEY_ROOT, org));
  const runs = await readDeployAttempts(io.github, SCHEMA_RELEASE.repository);
  return { live: { deploymentId: live.deploymentId, versionId: live.versionId, createdOn: live.createdOn, stoppedByMarker: live.stoppedByMarker }, markers, runs };
}

/** GitHub OIDC token (audience sts.amazonaws.com) for STS: in memory only. */
async function oidcToken(env: Record<string, string | undefined>, fetcher: typeof fetch): Promise<string> {
  const url = env.ACTIONS_ID_TOKEN_REQUEST_URL, bearer = env.ACTIONS_ID_TOKEN_REQUEST_TOKEN;
  if (!url || !bearer || !url.startsWith("https://")) refuse("backlog_ops_oidc_unavailable");
  const res = await fetcher(url + (url.includes("?") ? "&" : "?") + "audience=sts.amazonaws.com", {
    headers: { Authorization: `bearer ${bearer}`, Accept: "application/json" },
  });
  if (!res.ok) refuse("backlog_ops_oidc_failed");
  const value = ((await res.json()) as { value?: unknown }).value;
  if (typeof value !== "string" || value.split(".").length !== 3) refuse("backlog_ops_oidc_failed");
  return value;
}

export async function assumeRole(
  env: Record<string, string | undefined>,
  roleArn: string,
  region: string,
  sessionName: string,
  fetcher: typeof fetch = fetch,
) {
  const token = await oidcToken(env, fetcher);
  const body = new URLSearchParams({
    Action: "AssumeRoleWithWebIdentity", Version: "2011-06-15", RoleArn: roleArn,
    RoleSessionName: sessionName, WebIdentityToken: token, DurationSeconds: String(BACKLOG_OPS_SESSION_SECONDS),
  });
  const res = await fetcher(`https://sts.${region}.amazonaws.com/`, {
    method: "POST", headers: { "Content-Type": "application/x-www-form-urlencoded" }, body,
  });
  if (!res.ok) refuse("backlog_ops_sts_refused");
  const creds = parseStsCredentials(await res.text());
  checkStsExpiration(creds.expiration);
  return creds;
}

function writePrivate(path: string, value: unknown): void {
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const temp = path + ".tmp";
  writeFileSync(temp, JSON.stringify(value, null, 2) + "\n", { mode: 0o600 });
  renameSync(temp, path);
}

export type ChildSpec = ReturnType<typeof backlogOpsChildSpawn>;
/** Run the tool child: stdin from the spec, stdout collected (bounded), stderr to the step log. */
function runChild(child: ChildSpec): Promise<{ code: number; stdout: string }> {
  return new Promise((resolve) => {
    const p = spawn(child.command, child.args, { cwd: ROOT, env: child.env, stdio: [child.input === null ? "ignore" : "pipe", "pipe", "inherit"] });
    let out = "";
    p.stdout!.on("data", (chunk: Buffer) => { if (out.length < STDOUT_LIMIT) out += chunk.toString("utf8"); });
    if (child.input !== null) { p.stdin!.on("error", () => undefined); p.stdin!.end(child.input); }
    p.on("error", () => resolve({ code: 1, stdout: "" }));
    p.on("close", (c) => resolve({ code: c ?? 1, stdout: out }));
  });
}

export async function backlogOpsRun(
  env: Record<string, string | undefined>,
  deps: { fetcher?: typeof fetch; runChild?: (child: ChildSpec) => Promise<{ code: number; stdout: string }>;
    /**
     * admission-quiet-dry and marker-execute: the Cloudflare and GitHub reads of the stop check (defaults: fetch,
     * githubGet(GITHUB_TOKEN)).
     */
    cloudflare?: typeof fetch; github?: Get;
    /** admission-quiet-marker-dry: the store its marker reads use (default: S3 with the role session). */
    markerStore?: ObjectStore;
    /** The clock of marker-execute's quiet-receipt age checks (default Date.now), read afresh for each. */
    now?: () => number } = {},
) {
  // admission-quiet-marker-dry: before ANY check that can refuse (dispatch, scope, targets), the upload path is made to
  // hold a failing receipt of this invocation (markerQuietClaimUploadPath), so the always-run upload can never publish
  // an earlier file. Keyed on the raw mode input: a malformed dispatch of this mode is covered too.
  const markerPreexisting = env.BACKLOG_OPS_MODE === "admission-quiet-marker-dry" ? markerQuietClaimUploadPath(env) : false;
  const d = backlogOpsDispatch(env);
  if (env.GITHUB_SHA !== d.sha || !/^[1-9][0-9]*$/u.test(env.GITHUB_RUN_ID ?? "")) refuse("backlog_ops_checkout");
  // presence-dry's session id (and, for every other mode, that none was passed), before any credential. Never logged:
  // GitHub masks the secret's value, and no ::add-mask:: line is echoed for it.
  const session = backlogOpsPresenceSession(env, d);
  const scope = backlogOpsScope(env);
  // GitHub masks the secret's whole value; mask each org too, so a tool line naming one org never shows it.
  for (const org of scope.orgs ?? []) console.log(`::add-mask::${org}`);
  // Path B's allow-list and age (shape, scope), before any credential; its orgs masked too.
  const nhp = backlogOpsNoHeadParity(env, d, scope);
  for (const org of nhp?.orgs ?? []) console.log(`::add-mask::${org}`);
  const since = backlogOpsRevisionsSince(env, d);
  const catchupCreated = backlogOpsCatchupCreated(env, d, since);
  // The sweeper expectation's shape (and, for every other mode, that none was passed), before any credential.
  backlogOpsRearm(env, d);
  const clock = deps.now ?? Date.now;
  // admission-quiet-dry's stop_at (and marker-execute's stop) from the stop deploy's readback (and, for every other
  // mode, no stop window), before any credential. Only admission-quiet-dry's tool gets stop_at.
  const stop = backlogOpsStopAt(env, d), stopAt = isAdmissionQuiet(d.mode) ? stop?.stopAtMs ?? null : null;
  if (bindsStopDeploy(d.mode) && stop === null) refuse("backlog_ops_stop_window");
  // Its read-only Cloudflare token's shape (and, for every other mode, that none was passed).
  const cfToken = backlogOpsCloudflareToken(env, d);
  // admission-quiet-marker-dry: its stop_at exists only after PRE (below); the tool's arguments are shape-checked here
  // with a placeholder, before any credential, and built for real after PRE.
  const markerQuiet = isMarkerQuiet(d.mode);
  const t = backlogOpsTarget(env), spec = backlogOpsToolArgs(d, t, scope, isCatchup(d.mode) ? since : null, toolOf(d.mode) === "export" ? nhp : null, catchupCreated,
    markerQuiet ? 1 : stopAt);
  // The ledger target's shape, before any credential (backlog_ops_target_ledger_bucket / _region), and its receipt id.
  const ledger = backlogOpsLedgerId(d, backlogOpsLedgerTarget(env, t));
  checkBoundReceipts(env, d, undefined, since);
  const marker = backlogOpsMarkerStdin(env, d);
  // marker-execute: its quiet observation, fresh now, before any credential.
  const boundQuiet = backlogOpsMarkerQuiet(env, d, stop, undefined, clock());
  const nhpId = nhp?.id ?? BACKLOG_OPS_NO_HEAD_PARITY_NONE;
  const paths = backlogOpsPaths(env);
  // admission-quiet-marker-dry: the receipt artifact is uploaded on failure too (if: always()), so this mode never leaves
  // a file that could read as a pass. A receipt already present (it cannot be this run's) is overwritten with a failing
  // one before the refusal; otherwise a failing placeholder is written now, before any credential, and replaced only by
  // the final receipt after POST. A PRE refusal or an exception therefore leaves a failing receipt, never a stale pass.
  if (markerQuiet ? markerPreexisting : existsSync(paths.receipt)) refuse("backlog_ops_receipt_exists");
  // Credentials from here on: the database URL (backfill, export, presence) and the role session.
  const dbUrl = spec.needsDb ? toolDbUrl(env.SUPABASE_MIGRATION_OWNER_URL) : null;
  const aws = await assumeRole(env, backlogOpsRole(d, t), t.region, backlogOpsSessionName(d.mode, env.GITHUB_RUN_ID!), deps.fetcher);
  const child = markerQuiet ? null! : backlogOpsChildSpawn(env, d, aws, dbUrl, session, marker, stopAt);
  // admission-quiet-dry: the stop covers the scope and is in force right before the tool's reads; marker-execute: the
  // same and the fence mirror on, right before its write (refuses otherwise).
  const stopIo = stop === null ? null : { cloudflare: deps.cloudflare ?? fetch, github: deps.github ?? stopGithub(env.GITHUB_TOKEN) };
  if (stop !== null) await backlogOpsStopInForce(d, stop, scope.orgs ?? [], cfToken!, stopIo!);
  // marker-execute: the quiet observation is still fresh by a clock read after every other read, nothing awaited
  // between this and the spawn.
  if (boundQuiet !== null) checkMarkerQuietReceipt(boundQuiet.raw, boundQuiet.expect, clock());
  if (markerQuiet) return markerQuietRun(env, d, deps, { aws, dbUrl, session, marker, cfToken: cfToken!, orgs: scope.orgs ?? [], scopeId: scope.id, ledger, nhpId,
    receiptPath: paths.receipt, region: t.region, bucket: t.bucket, clock });
  const { code, stdout } = await (deps.runChild ?? runChild)(child);
  // ... and still after its last read or its write (the child has exited): a failure is bound into the receipt.
  let stopRefusal: string | null = null;
  if (stop !== null)
    stopRefusal = await backlogOpsStopInForce(d, stop, scope.orgs ?? [], cfToken!, stopIo!).then(() => null, (e) => String((e as { code?: unknown })?.code ?? "backlog_ops_stop_live_failed"));
  let receipt;
  try { receipt = backlogOpsReceipt(d, env.GITHUB_RUN_ID!, code, stdout, scope.id, ledger, nhpId); }
  catch (e) { receipt = backlogOpsReceipt(d, env.GITHUB_RUN_ID!, code || 1, JSON.stringify({ refused: (e as { code?: string }).code ?? "receipt" }), scope.id, ledger, nhpId); }
  if (stop !== null) receipt = backlogOpsWithStopInForce(receipt, stopRefusal);
  writePrivate(paths.receipt, receipt);
  console.log("backlog_ops_receipt " + JSON.stringify(receipt));
  return receipt.exitCode === 0 && code === 0 ? 0 : 1;
}

/**
 * admission-quiet-marker-dry's first act: whatever is at the receipt path is replaced by a failing receipt of this
 * invocation (refused backlog_ops_receipt_exists when a file was already there, backlog_ops_marker_quiet_incomplete
 * otherwise), written before any validation that can refuse. Only the final receipt after POST replaces it. Its fields
 * are fixed or shape-checked here (an invalid sha or run id is recorded as a placeholder), never other input. Returns
 * whether a file was already present (the run then refuses backlog_ops_receipt_exists). No RUNNER_TEMP: no upload path.
 * QUALIFICATION: this holds only once the placeholder write succeeds. If the write or the rename fails (a full disk, a
 * permission error), the prior file can remain intact; the run then fails (the error propagates, nothing else runs),
 * but an always-run upload could still publish that prior file. Workflow-level isolation (a fresh GitHub-hosted runner
 * per job, runner.temp owned by the job) is what covers that case, not this function.
 */
export function markerQuietClaimUploadPath(env: Record<string, string | undefined>): boolean {
  const temp = env.RUNNER_TEMP ?? "";
  if (!temp.startsWith("/")) return false;
  const path = join(temp, "backlog-ops-out", BACKLOG_OPS_RECEIPT_FILE), existed = existsSync(path);
  const sha = /^[0-9a-f]{40}$/u.test(env.BACKLOG_OPS_SHA ?? "") ? env.BACKLOG_OPS_SHA! : "0".repeat(40);
  const run = /^[1-9][0-9]{0,19}$/u.test(env.GITHUB_RUN_ID ?? "") ? env.GITHUB_RUN_ID! : "0";
  const code = existed ? "backlog_ops_receipt_exists" : "backlog_ops_marker_quiet_incomplete";
  writePrivate(path, backlogOpsReceipt({ mode: "admission-quiet-marker-dry", sha } as ReturnType<typeof backlogOpsDispatch>, run, 1,
    JSON.stringify({ verdict: "fail", gate: "marker_quiet_observation", refused: code })));
  return existed;
}

/**
 * admission-quiet-marker-dry, after the role session (Skip's review of the wiring design):
 *   PRE   a clock read before the first live read; live Worker + every scoped marker + the complete deploy history;
 *         markerStopBoundary; the PRE time recorded after those reads; markerQuietStopAt (a deploy attempt ending at or
 *         after the pad before PRE's first read refuses; an overlap with the boundary moves the quiet start to PRE). Any refusal throws: no tool, no receipt, no evidence.
 *   TOOL  the unchanged admission-quiet tool with --stop-at-ms quiet_stop_at_ms. Its stdout stays in memory: nothing of
 *         it is printed or written before POST.
 *   POST  the same reads; checkMarkerStopHeld and checkDeployAttemptsUnchanged. A refusal is bound into the receipt
 *         (held false), which then fails whatever the tool reported.
 * Only then is the receipt written and printed.
 */
async function markerQuietRun(env: Record<string, string | undefined>, d: ReturnType<typeof backlogOpsDispatch>,
  deps: { runChild?: (child: ChildSpec) => Promise<{ code: number; stdout: string }>; cloudflare?: typeof fetch; github?: Get; markerStore?: ObjectStore },
  c: { aws: { accessKeyId: string; secretAccessKey: string; sessionToken: string }; dbUrl: string | null; session: string | null; marker: ReturnType<typeof backlogOpsMarkerStdin>;
    cfToken: string; orgs: readonly string[]; scopeId: string; ledger: string; nhpId: string; receiptPath: string; region: string; bucket: string; clock: () => number }): Promise<number> {
  if (c.orgs.length === 0) refuse("backlog_ops_admission_scope");
  const io = { cloudflare: deps.cloudflare ?? fetch, github: deps.github ?? stopGithub(env.GITHUB_TOKEN) };
  const store = deps.markerStore ?? createS3Store({ bucket: c.bucket, region: c.region,
    credentials: { accessKeyId: c.aws.accessKeyId, secretAccessKey: c.aws.secretAccessKey, sessionToken: c.aws.sessionToken } }) as ObjectStore;
  const preStartedMs = c.clock(); // before PRE's first live read (the Worker): an attempt ending after it overlaps PRE
  const pre = await readMarkerStopSnapshot(c.orgs, c.cfToken, store, io);
  const boundary = markerStopBoundary(pre.live, pre.markers, c.orgs, c.clock());
  const preObservedMs = c.clock();
  const { quietStopAtMs, overlap } = markerQuietStopAt(pre.runs, boundary.boundaryMs, preObservedMs, preStartedMs);
  const child = backlogOpsChildSpawn(env, d, c.aws, c.dbUrl, c.session, c.marker, quietStopAtMs);
  const { code, stdout } = await (deps.runChild ?? runChild)(child);
  let refusal: string | null = null;
  try {
    const post = await readMarkerStopSnapshot(c.orgs, c.cfToken, store, io);
    checkMarkerStopHeld(pre, post, c.orgs);
    checkDeployAttemptsUnchanged(pre.runs, post.runs);
  } catch (e) { refusal = String((e as { code?: unknown })?.code ?? "backlog_ops_marker_stop_failed"); }
  let receipt;
  try { receipt = backlogOpsReceipt(d, env.GITHUB_RUN_ID!, code, stdout, c.scopeId, c.ledger, c.nhpId); }
  catch (e) { receipt = backlogOpsReceipt(d, env.GITHUB_RUN_ID!, code || 1, JSON.stringify({ refused: (e as { code?: string }).code ?? "receipt" }), c.scopeId, c.ledger, c.nhpId); }
  receipt = backlogOpsWithMarkerStop(receipt, { boundaryMs: boundary.boundaryMs, quietStopAtMs, overlap, deployRunsSeen: pre.runs.totalCount,
    orgEvidenceMs: boundary.orgEvidenceMs }, refusal);
  writePrivate(c.receiptPath, receipt);
  console.log("backlog_ops_receipt " + JSON.stringify(receipt));
  return receipt.exitCode === 0 && code === 0 ? 0 : 1;
}

if (import.meta.main)
  backlogOpsRun(process.env)
    .then((c) => { process.exitCode = c; })
    .catch((error) => {
      const code = (error as { code?: unknown })?.code;
      console.error("backlog_ops_refused " + (typeof code === "string" && /^[a-z0-9_]{1,64}$/u.test(code) ? code : "failed"));
      process.exitCode = 1;
    });
