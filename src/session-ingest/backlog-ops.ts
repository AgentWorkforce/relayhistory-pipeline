/**
 * Contract for the guarded backlog-ops workflow (.github/workflows/backlog-ops.yml): the one way the 0005 backlog
 * tools run against production. They are the fence backfill (scripts/upload-fence-backfill.ts), the accepted-stage
 * export (scripts/accepted-stage-export.ts) and the S3 drain (scripts/buffered-drain.ts); see
 * docs/decisions/0005-s3-native-upload-ledger.md "The buffered backlog" and docs/backlog-ops-workflow.md.
 *
 * Six modes, a dry and an execute of each tool. Every execute is dormant (BACKLOG_OPS_EXECUTE_ENABLED, flipped only
 * by a reviewed commit) and bound by a typed confirmation to earlier successful runs of this workflow at the same
 * commit:
 *   backfill-execute  DRY <backfill-dry run>
 *   export-execute    DRY <export-dry run> BACKFILL <backfill-execute run>
 *   drain-execute     DRY <drain-dry run>  BACKFILL <backfill-execute run> EXPORT <export-execute run>
 * The drain's BACKFILL must be fresh (BACKLOG_OPS_FRESH_BACKFILL_MS) and its EXPORT must come after it, because a
 * control made after a backfill is not in the fence (the drain's own --execute precondition).
 *
 * Refresh: a full backfill-execute takes longer than the drain's freshness window (its revisions section reads and
 * CAS-writes millions of shards), so the drain may instead bind a fresh REFRESH, its own two modes, which run the
 * backfill's fences and ownership sections only, beside the FULL backfill-execute it refreshes:
 *   backfill-refresh-dry      (binds nothing)
 *   backfill-refresh-execute  DRY <backfill-refresh-dry run>
 *   drain-execute             DRY <drain-dry run> BACKFILL <backfill-refresh-execute run> FULL <backfill-execute run> EXPORT <export-execute run>
 * A refresh's mode is in its run-name (display title) and its receipt's `mode`, so it can never satisfy a full-run
 * binding (export-execute's BACKFILL, the drain's FULL, or the drain's BACKFILL without FULL), nor a full run a
 * refresh binding. Its receipt must show fences and ownership complete and revisions not_run; every backfill-execute
 * receipt must show all three complete.
 * Why that is enough: after the scope's Worker HTTP admission stop (decision 0005's cutover order), no new upload
 * reaches SQL for those orgs, so nothing should write a revision, an ownership row or an owned lazy slot for them
 * (admission, and the SQL publish and seed paths that follow from what it admitted, write them); the full run's
 * revision shards and owner stubs then stay valid for its 24 h binding window. If any writer still moves one of those
 * rows, the fingerprint changes and the drain refuses: the argument is checked, not assumed. Only the controls can still move
 * (deletions and resets), reaching the drain through the fences, which the refresh re-runs with ownership; but they also
 * DELETE revision and ownership rows (ingest_apply_selection / ingest_apply_reset), so a control between FULL and the
 * refresh changes the fingerprint and the drain refuses stale: a new full run is then needed (fail-safe). The input fingerprint (upload-fence-backfill.ts
 * BackfillFingerprint: counts, the revisions' latest updated_at, the revision sum and content hashes of the ownership
 * and owned-slot rows, read at each run's start in one snapshot; with slots_read=org the owned-slot values are summed from
 * each org's slot cursor in that read's own snapshot instead) proves that assumption: FULL's and the refresh's must
 * be equal, field by field, or the drain refuses with backlog_ops_backfill_stale before any credential is read (also
 * when either receipt has no fingerprint, e.g. one from before this field). FULL must be under
 * BACKLOG_OPS_BINDING_MAX_AGE_MS old and created before the refresh; the refresh under BACKLOG_OPS_FRESH_BACKFILL_MS
 * old; the EXPORT created after the refresh (it records the fence views it read). The receipts of the
 * bound runs are downloaded and checked before any credential is read: every backfill section complete; the export
 * with failed = fence_late = orgs.incomplete = 0. The tools enforce the rest themselves: the export refuses while
 * the v2 claim-sessions reader gate is off (export_claim_sessions_gate_off), and the drain refuses beside a live
 * lease (96bulls/.drain/lock.json). The workflow never passes --checkpoint-file or --start-after: the drain's
 * create-only `drained` markers make a rerun skip what is written, so a restart only re-lists.
 *
 * Catch-up (decision 0005's two-phase cutover per org; docs/backlog-ops-workflow.md): phase A is a FULL
 * backfill-execute while the org still uploads through SQL; phase B, after the org's HTTP admission stop and the
 * Worker queue drained, is a CATCH-UP, its own two modes, binding that FULL:
 *   backfill-catchup-dry      FULL <backfill-execute run>                (no confirmation, as every dry mode)
 *   backfill-catchup-execute  DRY <backfill-catchup-dry run> FULL <backfill-execute run>
 *   drain-execute             DRY <drain-dry run> BACKFILL <backfill-catchup-execute run> FULL <backfill-execute run> EXPORT <export-execute run>
 * It runs all three sections, fences and ownership in full (as a refresh) and revisions with --revisions-since-ms t,
 * where t = FULL's created_at minus BACKLOG_OPS_CATCHUP_MARGIN_MS, computed by the gate from the GitHub API (never an
 * input) and handed to the credential step as a step output (BACKLOG_OPS_REVISIONS_SINCE_MS). Every revision row
 * changed after t is re-applied; every row unchanged since t existed when FULL began, so FULL read it; merges never
 * lower, so FULL + catch-up leave what one full run after the stop would. FULL: a successful backfill-execute at the
 * same sha, under BACKLOG_OPS_BINDING_MAX_AGE_MS old, exactly the catch-up's scope, created before the catch-up (and
 * before its DRY). The catch-up's receipt must show all three sections complete, failed 0 in each, and its
 * `revisions_since_ms` equal to t (so its DRY, and a drain's BACKFILL, bound the same FULL). A drain binds a catch-up
 * like a refresh (BACKFILL with FULL: fresh under BACKLOG_OPS_FRESH_BACKFILL_MS, FULL before it, the export after it)
 * but without the fingerprint check: the fingerprints differ by design (the org uploaded during FULL), and the
 * catch-up re-read everything that could have changed instead.
 *
 * Org scope (BACKLOG_OPS_ORGS): an optional environment secret on both environments (a secret, so this public
 * repository's logs mask it): comma-separated lowercase org UUIDs; unset or empty runs every org, as before. The org
 * ids never reach the repository, a log or a receipt: the receipt records only the scope's id (`all`, or `orgs_` +
 * 32 hex of the sorted list's sha256). Every bound run must carry the same scope as the run it feeds, except that an
 * unscoped (`all`) backfill or export may feed a scoped execute, but never as the drain's BACKFILL or FULL (exact
 * scope there: checkBoundReceipt `exact`). A receipt from before scoping has no scope and
 * counts as `all`. Scoping changes no tool rule: the drain still writes nothing for an org without its
 * fence-authority marker.
 *
 * Path B (no-head parity, docs/decisions/0005-s3-native-upload-ledger.md step 0b; default off): the export modes may
 * prove an absent control head by a fresh no_head parity row alone for the orgs in the environment SECRET
 * BACKLOG_OPS_NO_HEAD_PARITY_ORGS (same format as BACKLOG_OPS_ORGS, set identically on both environments or on
 * neither; every org must be in the run's BACKLOG_OPS_ORGS scope, so a scoped run is required), with the parity row's
 * maximum age in the environment variable BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS (digits, 60 to 21600, required
 * exactly when the list is set). Neither is a dispatch input: run inputs are public. The list reaches the export only
 * on its stdin pipe (never argv or a log); the age as --no-head-parity-max-age. The receipt records `no_head_parity`,
 * a hash of the sorted list and the age (`nhp_<32 hex>`), only when the list is set (so with it unset every receipt is
 * byte-identical to before). Binding, refusal-only: an export-execute refuses unless its dry run recorded the same
 * value (backlog_ops_bound_dry_no_head_parity), and a drain-execute refuses unless the export it binds recorded the
 * value its own environment gives (backlog_ops_bound_export_no_head_parity); a receipt without the field counts as
 * unset. The drain tool itself is unchanged and gets neither value. Every other mode refuses either variable set.
 * The parity age is checked by the export's SQL at each run's own verdict, so an execute re-checks it, never inherits
 * the dry run's.
 *
 * Receipts are counts only: every leaf a number, a boolean or a short lowercase code; any other string (an id, a
 * key, a URL) refuses the receipt. Errors carry fixed codes only.
 *
 * presence-dry (scripts/session-presence.ts, src/session-ingest/session-presence.ts) is a seventh, DRY-ONLY mode: a
 * counts-only look at ONE session for support diagnosis ("No conversation recorded yet"). There is no
 * presence-execute: the dispatch refuses it with backlog_ops_presence_dry_only before anything else, and every
 * execute-only path refuses the presence tool again. It binds nothing, runs in the dry environment with the read-only
 * role, and takes its session id only from the dry environment's secret SESSION_PRESENCE_SESSION
 * (backlogOpsPresenceSession), handed to the tool on its stdin pipe beside the database URL, never argv, a log or the
 * receipt.
 *
 * Marker (marker-dry, marker-execute; src/session-ingest/fence-authority-marker.ts): the per-org fence-authority marker
 * WITHOUT the W2 admission hold (owner decisions 253024802855415808: skip the W2 hold; 253029345053110272: build the
 * no-hold marker), decision 0005 rollout step 4. It comes after the org's catch-up and before its drain-execute (the
 * drain writes nothing of an org without one):
 *   marker-dry      BACKFILL <backfill-catchup-execute run> FULL <backfill-execute run>     (no confirmation)
 *   marker-execute  DRY <marker-dry run> BACKFILL <backfill-catchup-execute run> FULL <backfill-execute run>
 *                   STOP <stop_deploy_run> QUIET <quiet_run> ATTEST <scope id> worker_http_admission_off,control_mirror_on
 * BACKFILL is a catch-up only (never a refresh or a full run): under BACKLOG_OPS_FRESH_BACKFILL_MS old, created after
 * FULL, its receipt all three sections complete, failed 0 each and its t equal to the gate's; FULL a backfill-execute
 * under BACKLOG_OPS_BINDING_MAX_AGE_MS old; both exactly the run's scope of 1–64 orgs.
 * For the empty-ledger marker omit both backfills. The execute specifies EMPTY-LEDGER before ATTEST and binds
 * its empty-ledger dry. Both modes independently prove the SQL ledger empty in the same scope.
 * An execute's DRY is created after its BACKFILL and passed (orgs_refused 0), and its receipt's `bound_runs` names
 * exactly the execute's BACKFILL and FULL (backlog_ops_marker_dry_bindings). The ATTEST clause names its target, the
 * run's scope id (`orgs_<32 hex>`, as the marker-dry receipt's `scope` shows; the credential step refuses another,
 * backlog_ops_marker_attest_scope), and is the pinned human dispatcher's word for the two deployment facts the tool
 * cannot read: the Worker's HTTP admission stopped for the scope with its queue drained and turns on neon, and
 * INGEST_S3_FENCE_MIRROR on, both since before the catch-up was dispatched; the receipt records them.
 * Live stop binding (marker-execute only; the empty-ledger and with-backlog variants alike): the protected job itself
 * checks the present-tense part of that attestation right before the write, failing closed. The confirmation carries
 * `STOP <stop_deploy_run> QUIET <quiet_run>` immediately before ATTEST (after EMPTY-LEDGER when present).
 * stop_deploy_run is checked by the gate exactly as admission-quiet-dry's (its window as step outputs); quiet_run must
 * be a successful admission-quiet-dry of this workflow at this sha by the same pinned dispatcher, created after the
 * stop run, under BACKLOG_OPS_BINDING_MAX_AGE_MS old, with one unexpired receipt (backlog_ops_gate_quiet_run /
 * _artifact). Before any credential the credential step derives the stop from the readback (backlogOpsStopAt) and
 * verifies the quiet receipt (checkMarkerQuietReceipt: same scope, same stop run, stop_in_force, verdict pass over the
 * whole scope, its stop_at the readback's, its read3_end under BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS old). After the
 * role session and immediately before spawning the tool it proves the stop in force (admission-stop.ts: the live
 * Worker is the readback's deployment and version, INGEST_HTTP_ADMISSION_STOPPED_ORGS names every scoped org, no later
 * deploy) and the live INGEST_S3_FENCE_MIRROR exactly "on" (backlog_ops_stop_mirror), then re-checks the quiet
 * receipt's age with a fresh clock. Any failure refuses with no write. After the tool exits it re-runs the live checks;
 * a failure there is post-write evidence only, bound into the receipt (stop_in_force false, stop_refused, the tool's
 * summary unchanged, reconcile_required true, exit nonzero). The token is the execute environment's own
 * BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: until it is set there, every marker-execute refuses backlog_ops_stop_live_token.
 * What stays the dispatcher's word: the queue drained, turns on neon, and both facts holding since before the
 * catch-up. The tool PROVES
 * the rest (fence-authority-marker.ts): SQL unmoved since the catch-up (its input fingerprint re-read, and no control
 * since), the revision layout, and the re-arm sweeper (freshSweeperPass against the expectation in the protected
 * variables BACKLOG_OPS_REARM_*, backlogOpsRearmExpectation). It gets the read-only database URL (as the backfill
 * does), the gate's catch-up created_at (BACKLOG_OPS_CATCHUP_CREATED_MS, a step output, never an input) as
 * --catchup-created-ms, and on stdin the catch-up receipt's fingerprint, the revision entries the FULL and the catch-up
 * merged, and the sweeper expectation. It is
 * a ledger tool (it reads the revision shards through the routed ledger store).
 *
 * admission-quiet-dry (scripts/admission-quiet.ts, src/session-ingest/admission-quiet.ts) is a DRY-ONLY mode: a
 * read-only, point-in-time quiet observation of a scope of 1–64 orgs after its ingest-admission stop, before the
 * catch-up of the direct-S3 chain (not a fence: the fence-authority marker is; docs/backlog-ops-workflow.md
 * "Admission quiet (admission-quiet-dry)"). It binds no backlog-ops run and no confirmation; it names the deploy-private-ingest-worker run that stopped admission (stop_deploy_run, a run
 * id, never a typed time). The gate checks that run from the GitHub API (that workflow, main, a successful deploy,
 * under BACKLOG_OPS_BINDING_MAX_AGE_MS old, exactly one unexpired live-readback artifact) and hands the credential
 * step its created_at, updated_at and head sha as step outputs; the credential step reads stop_at from the downloaded
 * readback (its createdOn, the stopping version's deployment time), checked inside that run's lifetime and against
 * its commit (backlogOpsStopAt). Before the tool starts and again after its last read the credential step proves the stop
 * covers the scope and is still in force (admission-stop.ts: the live Worker's deployment and version are the
 * readback's and its INGEST_HTTP_ADMISSION_STOPPED_ORGS names every scoped org, read with the dry environment's
 * read-only Cloudflare token BACKLOG_OPS_CLOUDFLARE_READ_TOKEN; no later deploy-private-ingest-worker deploy). The tool
 * reads SQL 1 at T0 = max(now, stop_at + BACKLOG_OPS_QUIET_SETTLE_MS) then LISTs each org's admission inbox, and
 * quiet_seconds (default 600, 300..1800) after SQL 1 completed reads SQL 2, LIST 2, SQL 3 and LIST 3, each SQL read one
 * REPEATABLE READ READ ONLY transaction (admission-quiet.ts). It is a POINT-IN-TIME QUIET OBSERVATION, not a cutover
 * fence (the per-org fence-authority marker is that): the receipt carries gate "quiet_observation" and the observed
 * guarantee, is counts only, keyed org_1..org_n, records stop_in_force, and the run is green only on summary.verdict
 * "pass" with the stop still in force; a runner reads PASS as "quiet observed", never "drained forever".
 */
import { createHash } from "node:crypto";

/**
 * The deployment facts the dispatcher attests on a marker-execute (header, "Marker"), in this order. The ATTEST clause
 * of its confirmation is exactly MARKER_ATTEST_CLAUSE.
 */
export const MARKER_ATTESTATIONS = ["worker_http_admission_off", "control_mirror_on"] as const;
export type MarkerAttestation = (typeof MARKER_ATTESTATIONS)[number];
export const MARKER_ATTEST_CLAUSE = MARKER_ATTESTATIONS.join(",");

/** Execute modes stay refused until a reviewed commit flips this. Dry modes are always allowed. */
export const BACKLOG_OPS_EXECUTE_ENABLED: boolean = true;

export const BACKLOG_OPS_WORKFLOW = ".github/workflows/backlog-ops.yml";
export const BACKLOG_OPS_MODES = [
  "backfill-dry", "backfill-execute", "export-dry", "export-execute", "drain-dry", "drain-execute", "presence-dry",
  "backfill-refresh-dry", "backfill-refresh-execute", "backfill-catchup-dry", "backfill-catchup-execute",
  "marker-dry", "marker-execute", "verify-dry", "admission-quiet-dry",
] as const;
export type BacklogOpsMode = (typeof BACKLOG_OPS_MODES)[number];
/** The backfill's fences+ownership refresh (its tool is `backfill`; see the header). */
export const isRefresh = (mode: BacklogOpsMode) => mode.startsWith("backfill-refresh-");
/** The backfill's catch-up after a FULL run (its tool is `backfill`; see the header). */
export const isCatchup = (mode: BacklogOpsMode) => mode.startsWith("backfill-catchup-");
/** The no-hold fence-authority marker (its tool is `marker`; see the header). */
export const isMarker = (mode: BacklogOpsMode) => mode.startsWith("marker-");
/** The admission-quiet proof (dry only; its tool is `admission`; see the header). */
export const isAdmissionQuiet = (mode: BacklogOpsMode) => mode === "admission-quiet-dry";
/** A marker without either backfill binding must independently prove the whole scope has an empty SQL ledger. */
export const isEmptyLedgerMarker = (d: Pick<BacklogOpsDispatch, "mode" | "backfillRun" | "fullBackfillRun">) =>
  isMarker(d.mode) && d.backfillRun === null && d.fullBackfillRun === null;
/**
 * t = FULL's created_at minus this. FULL's tool starts after its created_at (gate, approval), so t is before FULL's
 * first read; the margin also covers clock skew between GitHub and the database, and a revision upsert's
 * transaction-start stamp (updated_at = now()) from a transaction begun up to this long before FULL was created.
 */
export const BACKLOG_OPS_CATCHUP_MARGIN_MS = 15 * 60 * 1000;
/** The input fingerprint every backfill receipt carries (upload-fence-backfill.ts BackfillFingerprint), field by field. */
export const BACKLOG_OPS_FINGERPRINT_FIELDS = [
  "revisions_count", "revisions_max_updated_ms", "revisions_hash", "ownership_count", "ownership_hash",
  "slots_owned_count", "slots_revision_sum", "slots_hash",
] as const;
export type BacklogOpsTool = "backfill" | "export" | "drain" | "presence" | "marker" | "verify" | "admission";
/**
 * Tools with a dry mode only: no `<tool>-execute` exists, is accepted or can be enabled. `verify` is the drain's
 * read-only record-level proof (scripts/buffered-drain.ts --verify): it writes nothing, so it has no execute.
 */
export const BACKLOG_OPS_DRY_ONLY_TOOLS: readonly BacklogOpsTool[] = ["presence", "verify", "admission"];
/** A dry-only tool's execute: `backlog_ops_<tool>_dry_only` (presence's code unchanged). */
const dryOnlyCode = (tool: string) => `backlog_ops_${tool}_dry_only`;
/** The receipt artifact of every run (retention 30 days) and its single file. */
export const BACKLOG_OPS_RECEIPT_ARTIFACT = "backlog-ops-receipt";
export const BACKLOG_OPS_RECEIPT_FILE = "backlog-ops-receipt.json";
export const BACKLOG_OPS_RECEIPT_CONTRACT = "backlog-ops-receipt/v1";
/** A bound dry run, backfill or export older than this cannot feed an execute. */
export const BACKLOG_OPS_BINDING_MAX_AGE_MS = 24 * 60 * 60 * 1000;
/** The drain's backfill must be this fresh: "a rerun of the fence backfill immediately before". */
export const BACKLOG_OPS_FRESH_BACKFILL_MS = 3 * 60 * 60 * 1000;
/** The role session (360 min). The operate job's timeout (355 min) is below it, so a tool never outlives its credentials. */
export const BACKLOG_OPS_SESSION_SECONDS = 6 * 60 * 60;
/**
 * The protected GitHub environments. Dry modes run in the schema release environment; every execute runs in its own
 * environment, so the write role can trust only that environment's OIDC subject and no other job in the schema
 * environment (this workflow's dry runs, or the other guarded operators there) can assume it. The environment is
 * derived from the mode here, never taken from an input.
 */
export const BACKLOG_OPS_DRY_ENVIRONMENT = "session-schema-production";
export const BACKLOG_OPS_EXECUTE_ENVIRONMENT = "session-backlog-execute";
export const backlogOpsEnvironment = (mode: BacklogOpsMode) =>
  isExecute(mode) ? BACKLOG_OPS_EXECUTE_ENVIRONMENT : BACKLOG_OPS_DRY_ENVIRONMENT;
/** A role session must outlive the job (355 min timeout) with this margin, or the run refuses before the tool starts. */
export const BACKLOG_OPS_MIN_SESSION_REMAINING_MS = 5 * 60 * 60 * 1000;
export const BACKLOG_OPS_MAX_OBJECTS_CEILING = 1_000_000;
/** slot_pace_ms's ceiling (ms): upload-fence-backfill.ts SLOT_PACE_MAX_MS. */
export const BACKLOG_OPS_SLOT_PACE_MAX_MS = 5_000;

/**
 * admission-quiet-dry (header): quiet_seconds bounds and default, the settle margin after the stop before read 1, the
 * per-statement timeout of its reads, and the stop deploy's workflow, run-name and readback artifact.
 */
export const BACKLOG_OPS_QUIET_DEFAULT_SECONDS = 600;
export const BACKLOG_OPS_QUIET_MIN_SECONDS = 300;
export const BACKLOG_OPS_QUIET_MAX_SECONDS = 1800;
export const BACKLOG_OPS_QUIET_SETTLE_MS = 60_000;
/** 45 s: five statements in each of the three reads, inside the tool's 15-minute slack (admission-quiet.ts budget). */
export const BACKLOG_OPS_QUIET_TIMEOUT = ["--statement-timeout-ms", "45000"] as const;
export const BACKLOG_OPS_STOP_WORKFLOW = ".github/workflows/deploy-private-ingest-worker.yml";
/** deploy-private-ingest-worker.yml's run-name for a deploy (`private-ingest ${mode} ${sha}`). */
export const backlogOpsStopRunName = (sha: string) => `private-ingest deploy ${sha}`;
/** deploy-private-ingest-worker.yml's readback artifact and its one file (scripts/private-ingest-ci.ts readback). */
export const BACKLOG_OPS_STOP_READBACK_ARTIFACT = "private-ingest-readback";
export const BACKLOG_OPS_STOP_READBACK_FILE = "private-ingest-readback.json";
export const BACKLOG_OPS_STOP_READBACK_STATUS = "PRIVATE_INGEST_LIVE_READBACK_PASS";
/**
 * The secret holding a read-only Cloudflare token (Workers Scripts: Read) for the live stop check: the dry environment's
 * for admission-quiet-dry, the execute environment's for marker-execute (header, "Marker": the live stop binding).
 */
export const BACKLOG_OPS_CLOUDFLARE_TOKEN_VAR = "BACKLOG_OPS_CLOUDFLARE_READ_TOKEN";
/**
 * marker-execute's live stop binding (header, "Marker"): the bound admission-quiet-dry receipt's read3_end (its last
 * SQL read's end, tool clock) may be at most this old, checked at entry before any credential and again with a fresh
 * clock immediately before the marker tool is spawned; and at most BACKLOG_OPS_MARKER_QUIET_SKEW_MS in the future
 * (clock skew between the quiet run's runner and this one).
 */
export const BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS = 10 * 60 * 1000;
export const BACKLOG_OPS_MARKER_QUIET_SKEW_MS = 60_000;
/** The modes that bind a stop deploy (stop_deploy_run) and check its live stop: admission-quiet-dry and marker-execute. */
export const bindsStopDeploy = (mode: BacklogOpsMode) => isAdmissionQuiet(mode) || mode === "marker-execute";

const SHA40 = /^[0-9a-f]{40}$/u;
const RUN_ID = /^[1-9][0-9]{0,19}$/u;
const BUCKET = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u;
const REGION = /^[a-z]{2}(-gov)?-[a-z]+-[0-9]$/u;
const KMS_KEY_ARN = /^arn:aws:kms:([a-z]{2}(?:-gov)?-[a-z]+-[0-9]):([0-9]{12}):key\/(?:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|mrk-[0-9a-f]{32})$/u;
const ROLE_ARN = /^arn:aws:iam::([0-9]{12}):role\/[A-Za-z0-9+=,.@_-]{1,64}$/u;
const CODE = /^[a-z][a-z0-9_]{0,39}$/u;
const ORG_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
const SCOPE_ID = /^(all|orgs_[0-9a-f]{32})$/u;
const LEDGER_ID = /^(none|ledger_[0-9a-f]{32})$/u;
const NHP_ID = /^(none|nhp_[0-9a-f]{32})$/u;
/** The most orgs one scoped run may name. */
export const BACKLOG_OPS_MAX_ORGS = 64;
const KEY = /^[a-z][a-z0-9_]{0,63}$/u;

export class BacklogOpsRefusal extends Error {
  constructor(readonly code: string) {
    super(code);
    this.name = "BacklogOpsRefusal";
  }
}
export function refuseBacklogOps(code: string): never {
  throw new BacklogOpsRefusal(code);
}
function refuse(code: string): never {
  throw new BacklogOpsRefusal(code);
}

export const toolOf = (mode: BacklogOpsMode): BacklogOpsTool => mode.split("-")[0] as BacklogOpsTool;
export const isExecute = (mode: BacklogOpsMode) => mode.endsWith("-execute");
/** An execute's own dry mode (`backfill-refresh-execute` -> `backfill-refresh-dry`). */
export const dryModeOf = (mode: BacklogOpsMode) => mode.replace(/-execute$/u, "-dry") as BacklogOpsMode;

export interface BacklogOpsDispatch {
  mode: BacklogOpsMode;
  sha: string;
  /** Execute only: the same tool's successful dry run at this commit. */
  dryRun: string | null;
  /** export-execute and drain-execute: a successful backfill-execute at this commit. */
  backfillRun: string | null;
  /** drain-execute: a successful export-execute at this commit, after the backfill. */
  exportRun: string | null;
  /**
   * drain-execute, optional: the FULL backfill-execute that `backfillRun` (then a backfill-refresh-execute or a
   * backfill-catchup-execute) refreshes or catches up. Null: the drain's backfill is a full backfill-execute, as
   * before. backfill-catchup-dry/-execute: required, the FULL the catch-up follows.
   */
  fullBackfillRun: string | null;
  /** Drain modes only: the per-run object budget (empty = unbounded). */
  maxObjects: number | null;
  /**
   * Backfill modes only (BACKLOG_OPS_SLOTS_READ, input slots_read): "org" reads a scoped run's owned slots once per org
   * through the org index (upload-fence-backfill.ts --slots-by-org); "heap" (the default, empty input) keeps the heap
   * block windows, byte-identical to before.
   */
  slotsRead: "heap" | "org";
  /**
   * Backfill modes with slotsRead "org" only (BACKLOG_OPS_SLOT_PACE_MS, input slot_pace_ms): the pause in ms between
   * the org slot cursor's FETCHes (upload-fence-backfill.ts --slot-pace-ms). Null (empty input, or "0") is unpaced and
   * passes no flag, so the argv is byte-identical to before.
   */
  slotPaceMs: number | null;
  /** marker-execute only: the scope id its ATTEST clause names (checked against the run's scope by the credential step). */
  attestScope: string | null;
  /**
   * Drain modes only (BACKLOG_OPS_REMATERIALIZE, input rematerialize = "on"): pass --rematerialize, the recovery of a
   * drain that ran before materialization (buffered-drain.ts `rematerialize`). Absent or false: no flag, argv, receipt
   * and confirmation byte-identical to before. A drain-execute's DRY must have recorded the same setting.
   */
  rematerialize?: boolean;
  /**
   * drain-execute only (BACKLOG_OPS_VERIFY_AFTER, input verify_after = "on"): pass --verify-after, the record-level proof
   * against a pre-drain canonical snapshot (buffered-drain.ts). Refused with max_objects (a bounded drain leaves stages
   * undrained). Its confirmation ends with VERIFY_AFTER and its receipt records verify_after and the proof's verdict
   * (`verified`). Absent or false: argv, receipt and confirmation byte-identical to before.
   */
  verifyAfter?: boolean;
  /**
   * admission-quiet-dry and marker-execute only (BACKLOG_OPS_STOP_DEPLOY_RUN, input stop_deploy_run; required on both):
   * the deploy-private-ingest-worker run whose live readback dates the admission stop. Absent on every other mode.
   */
  stopDeployRun?: string;
  /**
   * marker-execute only (BACKLOG_OPS_QUIET_RUN, input quiet_run; required): a successful admission-quiet-dry run of this
   * workflow at this sha that bound the same stop deploy (header, "Marker"). Absent on every other mode.
   */
  quietRun?: string;
  /** admission-quiet-dry only (BACKLOG_OPS_QUIET_SECONDS, input quiet_seconds): default 600, 300..1800. */
  quietSeconds?: number;
  confirmation: string;
}

/** The typed binding an execute must carry, exactly. */
export function backlogOpsConfirmation(d: Pick<BacklogOpsDispatch, "mode" | "sha" | "dryRun" | "backfillRun" | "exportRun"> &
  Partial<Pick<BacklogOpsDispatch, "fullBackfillRun" | "attestScope" | "rematerialize" | "verifyAfter" | "stopDeployRun" | "quietRun">>): string {
  return [d.mode.toUpperCase(), d.sha, "DRY", d.dryRun,
    ...(d.backfillRun ? ["BACKFILL", d.backfillRun] : []), ...(d.fullBackfillRun ? ["FULL", d.fullBackfillRun] : []),
    ...(d.exportRun ? ["EXPORT", d.exportRun] : []),
    // The rematerialize recovery is typed by the dispatcher too (a drain-execute only).
    ...(d.rematerialize === true && d.mode === "drain-execute" ? ["REMATERIALIZE"] : []),
    // So is the post-drain proof.
    ...(d.verifyAfter === true && d.mode === "drain-execute" ? ["VERIFY_AFTER"] : []),
    // The marker's deployment attestations, typed by the dispatcher (fence-authority-marker.ts MARKER_ATTESTATIONS).
    ...(d.mode === "marker-execute" && !d.backfillRun && !d.fullBackfillRun ? ["EMPTY-LEDGER"] : []),
    // The stop deploy and the quiet observation the credential step re-proves live before the write (header, "Marker").
    ...(d.mode === "marker-execute" ? ["STOP", d.stopDeployRun ?? "", "QUIET", d.quietRun ?? ""] : []),
    ...(d.mode === "marker-execute" ? ["ATTEST", d.attestScope ?? "", MARKER_ATTEST_CLAUSE] : [])].join(" ");
}

/** The dispatch inputs, checked before any GitHub read or credential. */
export function backlogOpsDispatch(
  env: Record<string, string | undefined>,
  enabled: boolean = BACKLOG_OPS_EXECUTE_ENABLED,
): BacklogOpsDispatch {
  const mode = env.BACKLOG_OPS_MODE ?? "", sha = env.BACKLOG_OPS_SHA ?? "";
  // A dry-only tool's execute is not a mode: refused with its own code, before the dormant switch is even read.
  for (const t of BACKLOG_OPS_DRY_ONLY_TOOLS) if (mode === `${t}-execute`) refuse(dryOnlyCode(t));
  if (mode === "admission-quiet-execute") refuse(dryOnlyCode("admission"));
  const dryRun = env.BACKLOG_OPS_DRY_RUN ?? "", backfillRun = env.BACKLOG_OPS_BACKFILL_RUN ?? "",
    exportRun = env.BACKLOG_OPS_EXPORT_RUN ?? "", maxObjects = env.BACKLOG_OPS_MAX_OBJECTS ?? "",
    fullBackfillRun = env.BACKLOG_OPS_FULL_BACKFILL_RUN ?? "", confirmation = env.BACKLOG_OPS_CONFIRMATION ?? "",
    slotsReadRaw = env.BACKLOG_OPS_SLOTS_READ ?? "", slotPaceRaw = env.BACKLOG_OPS_SLOT_PACE_MS ?? "",
    rematerializeRaw = env.BACKLOG_OPS_REMATERIALIZE ?? "", verifyAfterRaw = env.BACKLOG_OPS_VERIFY_AFTER ?? "",
    stopDeployRaw = env.BACKLOG_OPS_STOP_DEPLOY_RUN ?? "", quietRaw = env.BACKLOG_OPS_QUIET_SECONDS ?? "",
    quietRunRaw = env.BACKLOG_OPS_QUIET_RUN ?? "";
  if (!(BACKLOG_OPS_MODES as readonly string[]).includes(mode) || !SHA40.test(sha)) refuse("backlog_ops_inputs");
  const m = mode as BacklogOpsMode, tool = toolOf(m), execute = isExecute(m);
  if (execute && enabled !== true) refuse("backlog_ops_dormant");
  // The marker either binds both backfills on dry and execute, or proves the empty SQL ledger itself.
  const markerWithBackfill = tool === "marker" && (backfillRun !== "" || fullBackfillRun !== "");
  const wantsBackfill = tool === "marker" ? markerWithBackfill : execute && tool !== "backfill";
  const wantsExport = execute && tool === "drain";
  if (execute ? !RUN_ID.test(dryRun) : dryRun !== "") refuse("backlog_ops_dry_run");
  if (wantsBackfill ? !RUN_ID.test(backfillRun) : backfillRun !== "") refuse("backlog_ops_backfill_run");
  if (wantsExport ? !RUN_ID.test(exportRun) : exportRun !== "") refuse("backlog_ops_export_run");
  // FULL: optional on drain-execute (absent = the drain's backfill is a full one, as before), required on a catch-up,
  // refused everywhere else.
  if (isCatchup(m) || markerWithBackfill ? !RUN_ID.test(fullBackfillRun) : fullBackfillRun !== "" && (m !== "drain-execute" || !RUN_ID.test(fullBackfillRun)))
    refuse("backlog_ops_full_backfill_run");
  let budget: number | null = null;
  if (maxObjects !== "") {
    if (tool !== "drain" || !/^[1-9][0-9]{0,6}$/u.test(maxObjects) || Number(maxObjects) > BACKLOG_OPS_MAX_OBJECTS_CEILING)
      refuse("backlog_ops_max_objects");
    budget = Number(maxObjects);
  }
  if (!(slotsReadRaw === "" || slotsReadRaw === "heap" || (slotsReadRaw === "org" && tool === "backfill"))) refuse("backlog_ops_slots_read");
  const slotsRead: "heap" | "org" = slotsReadRaw === "org" ? "org" : "heap";
  // Digits only (no sign, space, exponent or leading zero), 0..BACKLOG_OPS_SLOT_PACE_MAX_MS, and only beside slots_read=org.
  if (slotPaceRaw !== "" && (slotsRead !== "org" || !/^(0|[1-9][0-9]{0,3})$/u.test(slotPaceRaw) || Number(slotPaceRaw) > BACKLOG_OPS_SLOT_PACE_MAX_MS))
    refuse("backlog_ops_slot_pace_ms");
  const slotPaceMs = slotPaceRaw === "" || slotPaceRaw === "0" ? null : Number(slotPaceRaw);
  // "on" (exactly) or empty, and "on" only for the drain's modes.
  if (!(rematerializeRaw === "" || (rematerializeRaw === "on" && tool === "drain"))) refuse("backlog_ops_rematerialize");
  const rematerialize = rematerializeRaw === "on";
  // "on" (exactly) or empty; "on" only for drain-execute, and never with a bounded drain.
  if (!(verifyAfterRaw === "" || (verifyAfterRaw === "on" && m === "drain-execute" && budget === null))) refuse("backlog_ops_verify_after");
  const verifyAfter = verifyAfterRaw === "on";
  // admission-quiet-dry: the stop deploy's run id (required; digits only, so never a typed time) and the quiet window
  // (digits, 300..1800; empty = 600). marker-execute: the stop deploy too (required) and its quiet run (required).
  // Every other mode must leave all three empty.
  const quiet = isAdmissionQuiet(m), markerExecute = m === "marker-execute";
  if (bindsStopDeploy(m) ? !RUN_ID.test(stopDeployRaw) : stopDeployRaw !== "") refuse("backlog_ops_stop_deploy_run");
  if (quietRaw !== "" && (!quiet || !/^[1-9][0-9]{2,3}$/u.test(quietRaw) || Number(quietRaw) < BACKLOG_OPS_QUIET_MIN_SECONDS ||
      Number(quietRaw) > BACKLOG_OPS_QUIET_MAX_SECONDS))
    refuse("backlog_ops_quiet_seconds");
  if (markerExecute ? !RUN_ID.test(quietRunRaw) : quietRunRaw !== "") refuse("backlog_ops_quiet_run");
  // The quiet run is a run of this workflow: never also one of the other bindings. (The stop deploy is another
  // workflow's run, checked by path in the gate.)
  const runs = [dryRun, backfillRun, exportRun, fullBackfillRun, quietRunRaw].filter((r) => r !== "");
  if (new Set(runs).size !== runs.length) refuse("backlog_ops_bindings");
  // marker-execute: the ATTEST clause's scope id, read from the confirmation (the gate has no scope secret); the whole
  // confirmation is then compared exactly, and the credential step compares the id with the run's scope.
  let attestScope: string | null = null;
  if (markerExecute) {
    const at = / STOP [1-9][0-9]{0,19} QUIET [1-9][0-9]{0,19} ATTEST (orgs_[0-9a-f]{32}) [^ ]+$/u.exec(confirmation);
    if (!at) refuse("backlog_ops_confirmation");
    attestScope = at[1]!;
  }
  const d: BacklogOpsDispatch = { mode: m, sha, dryRun: execute ? dryRun : null, backfillRun: wantsBackfill ? backfillRun : null,
    exportRun: wantsExport ? exportRun : null, fullBackfillRun: fullBackfillRun === "" ? null : fullBackfillRun, maxObjects: budget, slotsRead, slotPaceMs,
    attestScope, confirmation, ...(rematerialize ? { rematerialize: true } : {}), ...(verifyAfter ? { verifyAfter: true } : {}),
    ...(quiet ? { stopDeployRun: stopDeployRaw, quietSeconds: quietRaw === "" ? BACKLOG_OPS_QUIET_DEFAULT_SECONDS : Number(quietRaw) } : {}),
    ...(markerExecute ? { stopDeployRun: stopDeployRaw, quietRun: quietRunRaw } : {}) };
  if (execute ? confirmation !== backlogOpsConfirmation(d) : confirmation !== "") refuse("backlog_ops_confirmation");
  return d;
}

/** Bucket, region and key from the environment's protected variables, shape-checked. */
export interface BacklogOpsTarget { bucket: string; region: string; kmsKeyArn: string; dryRoleArn: string; executeRoleArn: string }
export function backlogOpsTarget(env: Record<string, string | undefined>): BacklogOpsTarget {
  const bucket = env.BACKLOG_OPS_BUCKET ?? "", region = env.BACKLOG_OPS_REGION ?? "", kmsKeyArn = env.BACKLOG_OPS_KMS_KEY_ARN ?? "",
    dryRoleArn = env.BACKLOG_OPS_DRY_ROLE_ARN ?? "", executeRoleArn = env.BACKLOG_OPS_EXECUTE_ROLE_ARN ?? "";
  if (!BUCKET.test(bucket) || bucket.includes("..")) refuse("backlog_ops_target_bucket");
  if (!REGION.test(region)) refuse("backlog_ops_target_region");
  const key = KMS_KEY_ARN.exec(kmsKeyArn);
  if (!key || key[1] !== region) refuse("backlog_ops_target_kms");
  const dry = ROLE_ARN.exec(dryRoleArn), exe = ROLE_ARN.exec(executeRoleArn);
  if (!dry || !exe || dry[1] !== key[2] || exe[1] !== key[2] || dryRoleArn === executeRoleArn) refuse("backlog_ops_target_roles");
  return { bucket, region, kmsKeyArn, dryRoleArn, executeRoleArn };
}

/**
 * The relocated upload ledger (docs/ledger-relocation.md) for the tools that write it: the environment's protected
 * variables BACKLOG_OPS_LEDGER_BUCKET and BACKLOG_OPS_LEDGER_REGION, both or neither (unset or empty: the ledger is in
 * BACKLOG_OPS_BUCKET). The bucket must differ from BACKLOG_OPS_BUCKET. Null when unset.
 */
export interface BacklogOpsLedgerTarget { bucket: string; region: string }
export function backlogOpsLedgerTarget(env: Record<string, string | undefined>, t: Pick<BacklogOpsTarget, "bucket">): BacklogOpsLedgerTarget | null {
  const bucket = env.BACKLOG_OPS_LEDGER_BUCKET ?? "", region = env.BACKLOG_OPS_LEDGER_REGION ?? "";
  if (bucket === "" && region === "") return null;
  if (!BUCKET.test(bucket) || bucket.includes("..") || bucket === t.bucket) refuse("backlog_ops_target_ledger_bucket");
  if (!REGION.test(region)) refuse("backlog_ops_target_ledger_region");
  return { bucket, region };
}

/**
 * The tools that take the ledger bucket: the backfill and the drain (they write ledger/**), and the marker (it reads
 * the revision shards for its layout verify).
 */
export const BACKLOG_OPS_LEDGER_TOOLS: readonly BacklogOpsTool[] = ["backfill", "drain", "marker", "verify"];

/**
 * The ledger variables every S3 tool child gets (the backfill, the export and the drain; never presence-dry, which
 * reads no S3), added by scripts/backlog-ops.ts to its allowlisted environment:
 * INGEST_LEDGER_HOME_GUARD=on, ALWAYS, so a single-bucket backfill or drain refuses (`ledger_home_moved`) once a
 * relocation wrote "moved" into BACKLOG_OPS_BUCKET's marker, instead of writing stale copies. The accepted-stage export
 * gets it too but never reads the marker (it writes no ledger key), so for the export the variable changes nothing.
 * For the ledger tools with a ledger target, also INGEST_LEDGER_BUCKET / INGEST_LEDGER_REGION, which route their
 * ledger/** keys to that bucket and require both markers to name it (BACKLOG_OPS_BUCKET's and the ledger bucket's
 * own). No endpoint is ever passed (AWS S3).
 */
export function backlogOpsLedgerEnv(d: Pick<BacklogOpsDispatch, "mode">, ledger: BacklogOpsLedgerTarget | null): Record<string, string> {
  // The presence and admission-quiet tools read no S3 at all: their environment stays exactly the allowlist (plus
  // presence's session on stdin).
  if (toolOf(d.mode) === "presence" || toolOf(d.mode) === "admission") return {};
  return {
    INGEST_LEDGER_HOME_GUARD: "on",
    ...(ledger && BACKLOG_OPS_LEDGER_TOOLS.includes(toolOf(d.mode)) ? { INGEST_LEDGER_BUCKET: ledger.bucket, INGEST_LEDGER_REGION: ledger.region } : {}),
  };
}

/**
 * The ledger target a run's tool was given, as recorded in its receipt: `none` (the tool takes no ledger bucket: the
 * export, presence, or a backfill / drain with BACKLOG_OPS_LEDGER_* unset) or `ledger_<32 hex>`, a hash of the bucket
 * and region. Never the name itself: receipts are echoed to this public repository's logs. An execute refuses unless
 * the ledger tools it binds recorded the same target (checkBoundReceipts, `backlog_ops_bound_<kind>_ledger`).
 */
export const BACKLOG_OPS_LEDGER_NONE = "none";
export function backlogOpsLedgerId(d: Pick<BacklogOpsDispatch, "mode">, ledger: BacklogOpsLedgerTarget | null): string {
  if (!ledger || !BACKLOG_OPS_LEDGER_TOOLS.includes(toolOf(d.mode))) return BACKLOG_OPS_LEDGER_NONE;
  return "ledger_" + createHash("sha256").update(`backlog-ops-ledger/v1\n${ledger.bucket}\n${ledger.region}`).digest("hex").slice(0, 32);
}

/** A run's org scope: the orgs (sorted, distinct) or null for every org, and its id for receipts. */
export interface BacklogOpsScope { orgs: string[] | null; id: string }
export const BACKLOG_OPS_SCOPE_ALL = "all";
/** BACKLOG_OPS_ORGS, from the environment secret: unset or empty = every org. */
export function backlogOpsScope(env: Record<string, string | undefined>): BacklogOpsScope {
  const raw = (env.BACKLOG_OPS_ORGS ?? "").trim();
  if (raw === "") return { orgs: null, id: BACKLOG_OPS_SCOPE_ALL };
  const parts = raw.split(",");
  if (parts.length > BACKLOG_OPS_MAX_ORGS || !parts.every((o) => ORG_UUID.test(o))) refuse("backlog_ops_scope");
  const orgs = [...new Set(parts)].sort();
  if (orgs.length !== parts.length) refuse("backlog_ops_scope");
  return { orgs, id: "orgs_" + createHash("sha256").update(orgs.join(",")).digest("hex").slice(0, 32) };
}

/** Path B (header): the allow-list, the parity row's maximum age and their receipt id. Null when off. */
export interface BacklogOpsNoHeadParity { orgs: string[]; maxAgeSeconds: number; id: string }
export const BACKLOG_OPS_NO_HEAD_PARITY_NONE = "none";
export const BACKLOG_OPS_NO_HEAD_PARITY_MIN_AGE_SECONDS = 60;
export const BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS = 6 * 60 * 60;
/** The tools that read Path B's variables: the export (uses them) and the drain (binds its export's record of them). */
const NHP_TOOLS: readonly BacklogOpsTool[] = ["export", "drain"];
export function backlogOpsNoHeadParity(env: Record<string, string | undefined>, d: Pick<BacklogOpsDispatch, "mode">, scope: BacklogOpsScope): BacklogOpsNoHeadParity | null {
  const raw = (env.BACKLOG_OPS_NO_HEAD_PARITY_ORGS ?? "").trim(), ageRaw = (env.BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS ?? "").trim();
  if (!NHP_TOOLS.includes(toolOf(d.mode))) {
    if (raw !== "" || ageRaw !== "") refuse("backlog_ops_no_head_parity_unexpected");
    return null;
  }
  if (raw === "") {
    if (ageRaw !== "") refuse("backlog_ops_no_head_parity_max_age");
    return null;
  }
  const parts = raw.split(",");
  if (parts.length > BACKLOG_OPS_MAX_ORGS || !parts.every((o) => ORG_UUID.test(o))) refuse("backlog_ops_no_head_parity_orgs");
  const orgs = [...new Set(parts)].sort();
  if (orgs.length !== parts.length) refuse("backlog_ops_no_head_parity_orgs");
  // At most the run's scope: a scoped run, every listed org in it.
  if (scope.orgs === null || !orgs.every((o) => scope.orgs!.includes(o))) refuse("backlog_ops_no_head_parity_scope");
  if (!/^[1-9][0-9]{1,4}$/u.test(ageRaw) || Number(ageRaw) < BACKLOG_OPS_NO_HEAD_PARITY_MIN_AGE_SECONDS || Number(ageRaw) > BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS)
    refuse("backlog_ops_no_head_parity_max_age");
  const maxAgeSeconds = Number(ageRaw);
  return { orgs, maxAgeSeconds, id: "nhp_" + createHash("sha256").update(`backlog-ops-no-head-parity/v1\n${orgs.join(",")}\n${maxAgeSeconds}`).digest("hex").slice(0, 32) };
}

/**
 * The backfill's paging for production. Its users page is a DISTINCT over six tables, one of which (ingest_batches)
 * has no index on the owner key, so every page scans in full: the tool's 30 s default timed out on the first page
 * (sqlstate_57014). Fewer, larger pages and the tool's maximum per-statement timeout. Each page is still its own
 * READ ONLY transaction.
 */
// History: --concurrency 16 (the tool's maximum) was used because a scoped full execute at 4 took over 3 h (~10.8M
// revision entries) and once had to bind the drain directly (BACKLOG_OPS_FRESH_BACKFILL_MS). The drain now binds a fresh
// refresh run plus a FULL run up to 24 h old, so the full run may be slow. S3 writes are per-key CAS with no shared hot
// key; SQL reads stay one transaction at a time on the connection.
// Middle load (2026-11-17, production owner's decision after the database IOPS raise to 12k): the backfill's native-slot
// scans were among the top statements by total time, so concurrency is halved to 8 at the original page sizes. A full
// run takes longer; it binds a drain only through the refresh path (FULL may be up to 24 h old).
export const BACKLOG_OPS_BACKFILL_PAGING = ["--page-size", "5000", "--row-page-size", "20000", "--statement-timeout-ms", "600000", "--concurrency", "8"] as const;
/**
 * The export's per-statement timeout (its reads over the buffer are as heavy as the backfill's), its page size and
 * concurrency. VERDICT_PAGE's per-stage work (the judged/kept CTEs filter materialized CTEs by
 * stage_token) grows with the page squared, so the whole export grows with the page size: the default 1000-key page
 * ran a scoped export-dry past the 355-min job limit, where 500 keys measured ~5 s a page on production. 250 keys x 16
 * kept the total near an hour; the lower-load 100-key pages below trade run time for database load (measure it on the dry run).
 */
// Lower load (2026-11-16): 100-key pages (per-page work grows with the page squared). The export must still be created
// after the refresh and the drain must start within 3 h of the refresh, so run it right after.
// Concurrency 16 (2026-11-19): --concurrency bounds only the export's object-store work (the per-user fence reads and
// the per-stage sidecar/proof reads and writes, accepted-stage-export.ts mapLimit); its SQL runs on one read-only
// connection, one VERDICT_PAGE at a time, whatever the concurrency. So the page size alone sets database load, and 4
// only serialized S3 round trips: a one-org production export ran past 3 h, mostly waiting on S3. 16 is the tool's
// maximum (MAX_EXPORT_CONCURRENCY).
export const BACKLOG_OPS_EXPORT_PAGING = ["--statement-timeout-ms", "600000", "--page-size", "100", "--concurrency", "16"] as const;

/**
 * The presence tool's per-statement timeout and total transaction budget. Its statements (the counts, the distinct-org
 * check and the two generation marker reads) run one after another in ONE REPEATABLE READ READ ONLY transaction on
 * the owner primary, each in its own savepoint. A statement that hits the 60 s timeout is null (count_timeout); the
 * 180 s budget caps the whole transaction. The final marker read keeps a reserve equal to the statement timeout, so
 * the counts and the distinct-org check share the budget minus the statement timeout (120 s) and the final marker
 * keeps up to 60 s. No statement starts with less than 1 s of its share left, and each statement's timeout is lowered
 * to what is left of its share, so the snapshot is held for about 3 min at most (budget_exhausted, counts null,
 * otherwise). Both flags are passed explicitly.
 */
export const BACKLOG_OPS_PRESENCE_TIMEOUT = ["--statement-timeout-ms", "60000", "--total-budget-ms", "180000"] as const;

/**
 * The catch-up's t (BACKLOG_OPS_REVISIONS_SINCE_MS, the gate's step output, never a dispatch input): an epoch ms, in the
 * past. Required for a catch-up, a marker with BACKFILL and a drain-execute with FULL; empty for every other
 * mode. Null when not needed.
 */
export function backlogOpsRevisionsSince(env: Record<string, string | undefined>, d: Pick<BacklogOpsDispatch, "mode" | "fullBackfillRun">, now = Date.now()): number | null {
  const raw = env.BACKLOG_OPS_REVISIONS_SINCE_MS ?? "";
  const wanted = isCatchup(d.mode) || (isMarker(d.mode) && d.fullBackfillRun !== null) || (d.mode === "drain-execute" && d.fullBackfillRun !== null);
  if (!wanted) {
    if (raw !== "") refuse("backlog_ops_revisions_since");
    return null;
  }
  if (!/^[1-9][0-9]{0,15}$/u.test(raw) || !Number.isSafeInteger(Number(raw)) || Number(raw) >= now) refuse("backlog_ops_revisions_since");
  return Number(raw);
}

/**
 * The marker's catch-up created_at (BACKLOG_OPS_CATCHUP_CREATED_MS, the gate's step output from the GitHub API, never a
 * dispatch input): an epoch ms in the past, after t. Required only when a marker binds a catch-up.
 */
export function backlogOpsCatchupCreated(env: Record<string, string | undefined>, d: Pick<BacklogOpsDispatch, "mode" | "backfillRun" | "fullBackfillRun">, revisionsSinceMs: number | null,
  now = Date.now()): number | null {
  const raw = env.BACKLOG_OPS_CATCHUP_CREATED_MS ?? "";
  if (!isMarker(d.mode) || isEmptyLedgerMarker(d)) {
    if (raw !== "") refuse("backlog_ops_catchup_created");
    return null;
  }
  if (!/^[1-9][0-9]{0,15}$/u.test(raw) || !Number.isSafeInteger(Number(raw)) || Number(raw) >= now || revisionsSinceMs === null || Number(raw) <= revisionsSinceMs)
    refuse("backlog_ops_catchup_created");
  return Number(raw);
}

/**
 * The serving re-arm sweeper the marker proves live (rearm-sweeper-receipt.ts RearmPassExpectation), from the execute
 * and dry environments' protected configuration, never from the store: the variables BACKLOG_OPS_REARM_NAMESPACE and
 * BACKLOG_OPS_REARM_CRONJOB (DNS names), BACKLOG_OPS_REARM_IMAGE_DIGESTS (comma-separated `sha256:<64 hex>`, at least
 * one), and BACKLOG_OPS_REARM_MAX_AGE_SECONDS (digits, 60 to BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS). No org list:
 * freshSweeperPass reads which orgs a pass covered from where its receipt is stored (the org's own scope, else `.all`),
 * and the short maximum age bounds how long a receipt outlives a narrowed sweeper. Its buckets are the run's:
 * BACKLOG_OPS_BUCKET and, when set, BACKLOG_OPS_LEDGER_BUCKET. Marker modes require all of it
 * (backlog_ops_rearm_expectation); every other mode refuses any of it set (backlog_ops_rearm_unexpected).
 */
export interface BacklogOpsRearm { namespace: string; cronJobName: string; imageDigests: string[]; maxAgeMs: number }
/**
 * The longest BACKLOG_OPS_REARM_MAX_AGE_SECONDS accepted (production uses 900). A receipt proves only that its pass
 * ran within the max age: a sweeper that stops covering an org stops writing that org's (or `.all`'s) receipt, so the
 * last one ages out this long after the last covering pass (old-template Jobs: docs/backlog-ops-workflow.md).
 */
export const BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS = 1800;
const REARM_VARS = ["BACKLOG_OPS_REARM_NAMESPACE", "BACKLOG_OPS_REARM_CRONJOB", "BACKLOG_OPS_REARM_IMAGE_DIGESTS", "BACKLOG_OPS_REARM_MAX_AGE_SECONDS"] as const;
const DNS = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/u;
export function backlogOpsRearm(env: Record<string, string | undefined>, d: Pick<BacklogOpsDispatch, "mode">): BacklogOpsRearm | null {
  const v = Object.fromEntries(REARM_VARS.map((k) => [k, (env[k] ?? "").trim()])) as Record<(typeof REARM_VARS)[number], string>;
  if (!isMarker(d.mode)) {
    if (REARM_VARS.some((k) => v[k] !== "")) refuse("backlog_ops_rearm_unexpected");
    return null;
  }
  const digests = v.BACKLOG_OPS_REARM_IMAGE_DIGESTS.split(",");
  const age = v.BACKLOG_OPS_REARM_MAX_AGE_SECONDS;
  if (!DNS.test(v.BACKLOG_OPS_REARM_NAMESPACE) || !DNS.test(v.BACKLOG_OPS_REARM_CRONJOB) || digests.length > 16 ||
      !digests.every((x) => /^sha256:[0-9a-f]{64}$/u.test(x)) || new Set(digests).size !== digests.length ||
      !/^[1-9][0-9]{1,4}$/u.test(age) || Number(age) < 60 || Number(age) > BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS)
    refuse("backlog_ops_rearm_expectation");
  return { namespace: v.BACKLOG_OPS_REARM_NAMESPACE, cronJobName: v.BACKLOG_OPS_REARM_CRONJOB, imageDigests: digests, maxAgeMs: Number(age) * 1000 };
}

/**
 * The stop deploy's window (admission-quiet-dry and marker-execute only): the gate's step outputs from the GitHub API,
 * never dispatch inputs. BACKLOG_OPS_STOP_RUN_CREATED_MS and BACKLOG_OPS_STOP_RUN_UPDATED_MS (epoch ms, created <
 * updated <= now) and BACKLOG_OPS_STOP_RUN_SHA (its head sha). Every other mode refuses any of them set
 * (backlog_ops_stop_unexpected).
 */
export interface BacklogOpsStopWindow { createdMs: number; updatedMs: number; sha: string }
const STOP_VARS = ["BACKLOG_OPS_STOP_RUN_CREATED_MS", "BACKLOG_OPS_STOP_RUN_UPDATED_MS", "BACKLOG_OPS_STOP_RUN_SHA"] as const;
const EPOCH_MS = /^[1-9][0-9]{0,15}$/u;
export function backlogOpsStopWindow(env: Record<string, string | undefined>, d: Pick<BacklogOpsDispatch, "mode">, now = Date.now()): BacklogOpsStopWindow | null {
  const v = Object.fromEntries(STOP_VARS.map((k) => [k, env[k] ?? ""])) as Record<(typeof STOP_VARS)[number], string>;
  if (!bindsStopDeploy(d.mode)) {
    if (STOP_VARS.some((k) => v[k] !== "")) refuse("backlog_ops_stop_unexpected");
    return null;
  }
  const created = v.BACKLOG_OPS_STOP_RUN_CREATED_MS, updated = v.BACKLOG_OPS_STOP_RUN_UPDATED_MS;
  if (!EPOCH_MS.test(created) || !EPOCH_MS.test(updated) || !SHA40.test(v.BACKLOG_OPS_STOP_RUN_SHA) ||
      !Number.isSafeInteger(Number(created)) || !Number.isSafeInteger(Number(updated)) || !(Number(created) < Number(updated)) || Number(updated) > now)
    refuse("backlog_ops_stop_window");
  return { createdMs: Number(created), updatedMs: Number(updated), sha: v.BACKLOG_OPS_STOP_RUN_SHA };
}

/** GitHub run times are whole seconds (truncated); the readback's are milliseconds. */
const GITHUB_TIME_GRANULARITY_MS = 1000;
const ISO_TIME = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})$/u;
/**
 * stop_at (epoch ms) from the stop deploy's downloaded live readback (scripts/private-ingest-ci.ts readback, artifact
 * BACKLOG_OPS_STOP_READBACK_ARTIFACT): its `status` the readback pass, its `sourceCommit` the run's head sha
 * (backlog_ops_stop_readback_commit), and its `createdOn` (the live deployment's creation, the moment the stopping
 * version took all traffic) and `at` (the readback itself) inside the run's lifetime, createdOn <= at
 * (backlog_ops_stop_readback_window; `at` may trail the run's whole-second updated_at by under a second). A deploy that created no new deployment (its createdOn before the run) is
 * refused: bind the deploy that did. Its deploymentId and versionId (UUIDs) are what the live stop must still be
 * (admission-stop.ts checkLiveStop). Anything else unreadable or misshapen refuses backlog_ops_stop_readback.
 */
export interface BacklogOpsStop { stopAtMs: number; deploymentId: string; versionId: string }
export function backlogOpsStopAtFromReadback(raw: string, w: BacklogOpsStopWindow, now = Date.now()): BacklogOpsStop {
  let r: Record<string, any> | null;
  try { r = obj(JSON.parse(raw)); } catch { r = null; }
  if (!r || r.status !== BACKLOG_OPS_STOP_READBACK_STATUS || typeof r.createdOn !== "string" || !ISO_TIME.test(r.createdOn) ||
      typeof r.at !== "string" || !ISO_TIME.test(r.at) || typeof r.deploymentId !== "string" || !ORG_UUID.test(r.deploymentId) ||
      typeof r.versionId !== "string" || !ORG_UUID.test(r.versionId))
    refuse("backlog_ops_stop_readback");
  if (r.sourceCommit !== w.sha) refuse("backlog_ops_stop_readback_commit");
  const stopAt = Date.parse(r.createdOn), at = Date.parse(r.at);
  if (!Number.isSafeInteger(stopAt) || !Number.isSafeInteger(at)) refuse("backlog_ops_stop_readback");
  if (stopAt < w.createdMs || stopAt > at || at >= w.updatedMs + GITHUB_TIME_GRANULARITY_MS || stopAt >= now) refuse("backlog_ops_stop_readback_window");
  return { stopAtMs: stopAt, deploymentId: r.deploymentId, versionId: r.versionId };
}

/**
 * The read-only Cloudflare token for the live stop check (admission-quiet-dry and marker-execute only; the workflow
 * passes the mode's environment's secret BACKLOG_OPS_CLOUDFLARE_READ_TOKEN to the credential step for those modes
 * alone, never to the tool). Missing or misshapen refuses backlog_ops_stop_live_token (so a marker-execute fails closed
 * until the execute environment holds one); any other mode must see it empty (backlog_ops_stop_live_token_unexpected).
 * The value is never in an error.
 */
export function backlogOpsCloudflareToken(env: Record<string, string | undefined>, d: Pick<BacklogOpsDispatch, "mode">): string | null {
  const raw = (env[BACKLOG_OPS_CLOUDFLARE_TOKEN_VAR] ?? "").trim();
  if (!bindsStopDeploy(d.mode)) {
    if (raw !== "") refuse("backlog_ops_stop_live_token_unexpected");
    return null;
  }
  if (!/^[A-Za-z0-9_-]{20,200}$/u.test(raw)) refuse("backlog_ops_stop_live_token");
  return raw;
}

/** Fixed argv for the tool: the scope's validated orgs only, never a checkpoint, a start key or an unvalidated value. */
export function backlogOpsToolArgs(d: BacklogOpsDispatch, t: BacklogOpsTarget, scope: BacklogOpsScope = { orgs: null, id: BACKLOG_OPS_SCOPE_ALL },
  revisionsSinceMs: number | null = null, noHeadParity: BacklogOpsNoHeadParity | null = null, catchupCreatedMs: number | null = null,
  stopAtMs: number | null = null): { script: string; args: string[]; needsDb: boolean } {
  const tool = toolOf(d.mode), execute = isExecute(d.mode);
  // stop_at reaches the admission-quiet tool only (backlogOpsStopAtFromReadback), and that tool always gets one.
  if (!isAdmissionQuiet(d.mode) && stopAtMs !== null) refuse("backlog_ops_stop_unexpected");
  if (isAdmissionQuiet(d.mode) && (stopAtMs === null || !Number.isSafeInteger(stopAtMs) || stopAtMs < 1)) refuse("backlog_ops_stop_readback");
  // Path B reaches the export only (its orgs on stdin, backlogOpsChildSpawn; its age here).
  if (noHeadParity !== null && tool !== "export") refuse("backlog_ops_no_head_parity_unexpected");
  // A catch-up needs its t (backlogOpsRevisionsSince); nothing else passes one.
  if (isCatchup(d.mode) !== (revisionsSinceMs !== null) || (revisionsSinceMs !== null && (!Number.isSafeInteger(revisionsSinceMs) || revisionsSinceMs < 1)))
    refuse("backlog_ops_revisions_since");
  if (tool === "presence") {
    // Dry only, no bucket, region or key (it reads no S3): the per-statement timeout, the budget and the scope's orgs.
    if (execute) refuse(dryOnlyCode("presence"));
    return { script: "scripts/session-presence.ts", args: ["--dry-run", ...BACKLOG_OPS_PRESENCE_TIMEOUT, ...(scope.orgs ?? []).flatMap((o) => ["--org", o])], needsDb: true };
  }
  if (tool === "marker") {
    if (scope.orgs === null || scope.orgs.length === 0 || scope.orgs.length > BACKLOG_OPS_MAX_ORGS) refuse("backlog_ops_marker_scope");
    const empty = isEmptyLedgerMarker(d);
    if (empty ? catchupCreatedMs !== null : catchupCreatedMs === null || !Number.isSafeInteger(catchupCreatedMs) || catchupCreatedMs < 1)
      refuse("backlog_ops_catchup_created");
    return { script: "scripts/fence-authority-marker.ts", args: [execute ? "--execute" : "--dry-run", "--bucket", t.bucket, "--region", t.region,
      ...(execute ? ["--kms-key-arn", t.kmsKeyArn, "--attest", MARKER_ATTEST_CLAUSE, "--attest-scope", d.attestScope!] : []),
      ...(empty ? ["--empty-ledger"] : ["--catchup-created-ms", String(catchupCreatedMs)]),
      ...scope.orgs.flatMap((o) => ["--org", o])], needsDb: true };
  }
  if (catchupCreatedMs !== null) refuse("backlog_ops_catchup_created");
  if (tool === "admission") {
    // Dry only, read-only, no bucket, region or key (it reads no S3): stop_at, the quiet window, the per-statement
    // timeout and the scope's 1-64 orgs (sorted by backlogOpsScope; the receipt keys them org_1..org_n in that order).
    if (execute || !isAdmissionQuiet(d.mode)) refuse(dryOnlyCode("admission"));
    if (scope.orgs === null || scope.orgs.length === 0 || scope.orgs.length > BACKLOG_OPS_MAX_ORGS) refuse("backlog_ops_admission_scope");
    const q = d.quietSeconds;
    if (!Number.isSafeInteger(q) || q! < BACKLOG_OPS_QUIET_MIN_SECONDS || q! > BACKLOG_OPS_QUIET_MAX_SECONDS) refuse("backlog_ops_quiet_seconds");
    return { script: "scripts/admission-quiet.ts", args: ["--dry-run", "--bucket", t.bucket, "--region", t.region, "--stop-at-ms", String(stopAtMs), "--quiet-seconds", String(q),
      ...BACKLOG_OPS_QUIET_TIMEOUT, ...scope.orgs.flatMap((o) => ["--org", o])], needsDb: true };
  }
  if (tool === "verify") {
    // Read-only, no key, no budget: the drain tool's own --verify mode over the scope's orgs (every org when unscoped).
    if (execute) refuse(dryOnlyCode("verify"));
    return { script: "scripts/buffered-drain.ts", args: ["--verify", "--bucket", t.bucket, "--region", t.region, ...(scope.orgs ?? []).flatMap((o) => ["--org", o])], needsDb: false };
  }
  const script = { backfill: "scripts/upload-fence-backfill.ts", export: "scripts/accepted-stage-export.ts", drain: "scripts/buffered-drain.ts" }[tool];
  const args = [execute ? "--execute" : "--dry-run", "--bucket", t.bucket, "--region", t.region,
    ...(execute ? ["--kms-key-arn", t.kmsKeyArn] : []),
    ...(tool === "backfill" ? BACKLOG_OPS_BACKFILL_PAGING : tool === "export" ? BACKLOG_OPS_EXPORT_PAGING : []),
    // A refresh: the fences and ownership sections only (the tool's closed --section set); a full run passes none (all).
    ...(isRefresh(d.mode) ? ["--section", "fences", "--section", "ownership"] : []),
    // A catch-up: all three sections, the revisions only those updated since t.
    ...(isCatchup(d.mode) ? ["--section", "fences", "--section", "ownership", "--section", "revisions", "--revisions-since-ms", String(revisionsSinceMs)] : []),
    // Opt-in (slots_read=org), default off: the per-org index read of the owned slots.
    ...(tool === "backfill" && d.slotsRead === "org" ? ["--slots-by-org"] : []),
    // Opt-in (slot_pace_ms, with slots_read=org only): the paced org slot read.
    ...(tool === "backfill" && d.slotsRead === "org" && d.slotPaceMs !== null ? ["--slot-pace-ms", String(d.slotPaceMs)] : []),
    ...(tool === "drain" && d.maxObjects !== null ? ["--max-objects", String(d.maxObjects)] : []),
    ...(tool === "drain" && d.rematerialize === true ? ["--rematerialize"] : []),
    ...(d.mode === "drain-execute" && d.verifyAfter === true ? ["--verify-after"] : []),
    ...(scope.orgs ?? []).flatMap((o) => ["--org", o]),
    ...(noHeadParity !== null ? ["--no-head-parity-max-age", String(noHeadParity.maxAgeSeconds)] : [])];
  return { script, args, needsDb: tool !== "drain" };
}

/** The role for a mode: dry modes get the read-only role, executes the writer role. */
export const backlogOpsRole = (d: BacklogOpsDispatch, t: BacklogOpsTarget) => {
  if (isExecute(d.mode) && BACKLOG_OPS_DRY_ONLY_TOOLS.includes(toolOf(d.mode))) refuse(dryOnlyCode(toolOf(d.mode)));
  return isExecute(d.mode) ? t.executeRoleArn : t.dryRoleArn;
};

/**
 * presence-dry's one session id, from the dry environment's secret SESSION_PRESENCE_SESSION (trimmed as
 * BACKLOG_OPS_ORGS is): a lowercase UUID or a bounded [A-Za-z0-9_-]{8,128} token. Missing or empty refuses
 * backlog_ops_presence_session_missing, any other shape backlog_ops_presence_session_invalid; the value is never in
 * an error. Every other mode must see it empty (the workflow passes it only to presence-dry):
 * backlog_ops_presence_session_unexpected. Returns null for those modes.
 */
export const SESSION_PRESENCE_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;
export const SESSION_PRESENCE_TOKEN = /^[A-Za-z0-9_-]{8,128}$/u;
export const isPresenceSession = (v: string) => SESSION_PRESENCE_UUID.test(v) || SESSION_PRESENCE_TOKEN.test(v);
export function backlogOpsPresenceSession(env: Record<string, string | undefined>, d: Pick<BacklogOpsDispatch, "mode">): string | null {
  const raw = (env.SESSION_PRESENCE_SESSION ?? "").trim();
  if (toolOf(d.mode) !== "presence") {
    if (raw !== "") refuse("backlog_ops_presence_session_unexpected");
    return null;
  }
  if (raw === "") refuse("backlog_ops_presence_session_missing");
  if (!isPresenceSession(raw)) refuse("backlog_ops_presence_session_invalid");
  return raw;
}

/**
 * Counts only: every key a lowercase identifier, every leaf a finite number, a boolean, null or a short lowercase
 * code. A string that is not a code (an org id, a key, a URL, a message) refuses the whole receipt.
 */
export function countsOnly(value: unknown, depth = 0): unknown {
  if (depth > 6) refuse("backlog_ops_receipt_shape");
  if (value === null || typeof value === "boolean") return value;
  if (typeof value === "number") { if (!Number.isFinite(value)) refuse("backlog_ops_receipt_shape"); return value; }
  if (typeof value === "string") { if (!CODE.test(value)) refuse("backlog_ops_receipt_string"); return value; }
  if (typeof value !== "object" || Array.isArray(value)) refuse("backlog_ops_receipt_shape");
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    if (!KEY.test(k)) refuse("backlog_ops_receipt_key");
    out[k] = countsOnly(v, depth + 1);
  }
  return out;
}

export interface BacklogOpsReceipt {
  contract: typeof BACKLOG_OPS_RECEIPT_CONTRACT;
  mode: BacklogOpsMode;
  sha: string;
  run: string;
  /** The org scope's id (backlogOpsScope): `all` or `orgs_<32 hex>`; never an org id. */
  scope: string;
  /** The ledger target's id (backlogOpsLedgerId): `none` or `ledger_<32 hex>`; never a bucket name. */
  ledger: string;
  /** Path B's id (backlogOpsNoHeadParity): present only when its allow-list is set; never an org id. */
  no_head_parity?: string;
  /** drain-execute with verify_after only: the flag, and whether the tool's summary carried a passing proof. */
  verify_after?: true;
  verified?: boolean;
  /** Marker modes only: the catch-up and FULL runs this run bound (a marker-execute must bind exactly its dry's pair). */
  bound_runs?: { backfill: string; full: string };
  /**
   * admission-quiet-dry and marker-execute only: the deploy-private-ingest-worker run its stop came from (a run id,
   * digits only).
   */
  stop_deploy_run?: string;
  /** marker-execute only: the admission-quiet-dry run it bound (a run id, digits only). */
  quiet_run?: string;
  /** admission-quiet-dry only: what the run is, always "quiet_observation" (a point-in-time observation, never a fence). */
  gate?: "quiet_observation";
  /**
   * admission-quiet-dry and marker-execute only: whether the live stop (and, for the marker, the fence mirror) still
   * held after the tool exited (admission-stop.ts), and the fixed refusal code when not. False makes the run fail
   * whatever the tool reported.
   */
  stop_in_force?: boolean;
  stop_refused?: string;
  /**
   * marker-execute only, and only when the after-tool live check failed: the tool may have written markers while the
   * stop or the mirror was not what it attested, so the summary (written / present counts) is kept exactly as the tool
   * reported it and the run must be reconciled by hand; a retry never assumes zero writes.
   */
  reconcile_required?: true;
  exitCode: number;
  summary: unknown;
}

/**
 * admission-quiet-dry (after its last read) and marker-execute (after the write): the after-tool live check's outcome
 * bound into the receipt (null: it held). The summary is never touched; a marker-execute refusal also sets
 * reconcile_required.
 */
export function backlogOpsWithStopInForce(r: BacklogOpsReceipt, refusal: string | null): BacklogOpsReceipt {
  if (!bindsStopDeploy(r.mode)) refuse("backlog_ops_stop_unexpected");
  if (refusal !== null && !/^backlog_ops_[a-z0-9_]{1,40}$/u.test(refusal)) refusal = "backlog_ops_stop_live_failed";
  return { ...r, stop_in_force: refusal === null, ...(refusal === null ? {} : { stop_refused: refusal }),
    ...(refusal !== null && r.mode === "marker-execute" ? { reconcile_required: true as const } : {}),
    exitCode: refusal === null ? r.exitCode : (r.exitCode || 1) };
}

/**
 * An admission-quiet summary's guarantee against its direct-path counts (pure; checkMarkerQuietReceipt, and mirrored
 * exactly by scripts/ops/direct-s3-empty-cohort.sh verify_quiet). In order: the guarantee present
 * (backlog_ops_bound_quiet_guarantee_missing) and one of BACKLOG_OPS_QUIET_GUARANTEES (_guarantee_unknown); every
 * inbox_direct_r* count, per org and total, a non-negative integer (_direct_counts); a positive one only under
 * observed_quiet_direct_waiting (_direct_downgraded), which needs one (_direct_empty); and, when any direct field is
 * present (a counted receipt): rows for exactly org_1..org_N, N the declared orgs (_direct_rows); for each round every
 * org result carries it and the per-org values sum exactly to the total (_direct_total_missing when the total is absent,
 * _direct_sum otherwise); each row's own guarantee in the closed set and agreeing with its counts, direct_waiting iff one
 * is positive (_row_guarantee); and the run's guarantee exactly the rows' weakest (_row_combination). A legacy receipt
 * with no direct field passes.
 */
export function checkQuietGuarantee(s: Record<string, any>): void {
  if (typeof s.guarantee !== "string") refuse("backlog_ops_bound_quiet_guarantee_missing");
  if (!BACKLOG_OPS_QUIET_GUARANTEES.includes(s.guarantee)) refuse("backlog_ops_bound_quiet_guarantee_unknown");
  const rounds = ["inbox_direct_r1", "inbox_direct_r2", "inbox_direct_r3"];
  const totals = obj(s.totals) ?? {}, orgs = Object.values(obj(s.org_results) ?? {}).map((r) => obj(r) ?? {});
  const present: unknown[] = [];
  for (const k of rounds) {
    if (k in totals) present.push(totals[k]);
    for (const o of orgs) if (k in o) present.push(o[k]);
  }
  if (!present.every((n) => Number.isSafeInteger(n) && (n as number) >= 0)) refuse("backlog_ops_bound_quiet_direct_counts");
  const direct = present.some((n) => (n as number) > 0);
  if (direct && s.guarantee !== "observed_quiet_direct_waiting") refuse("backlog_ops_bound_quiet_direct_downgraded");
  if (!direct && s.guarantee === "observed_quiet_direct_waiting") refuse("backlog_ops_bound_quiet_direct_empty");
  if (present.length === 0) return;
  // A counted receipt: rows for exactly org_1..org_N (N the declared org count), no gap, none missing, none extra.
  const rows = obj(s.org_results) ?? {}, n = s.orgs;
  if (!Number.isSafeInteger(n) || n < 1 || Object.keys(rows).length !== n ||
      !Array.from({ length: n }, (_, i) => `org_${i + 1}`).every((k) => Object.prototype.hasOwnProperty.call(rows, k)))
    refuse("backlog_ops_bound_quiet_direct_rows");
  for (const k of rounds) {
    if (!(k in totals)) refuse("backlog_ops_bound_quiet_direct_total_missing");
    if (orgs.some((o) => !(k in o)) || orgs.reduce((n, o) => n + (o[k] as number), 0) !== totals[k]) refuse("backlog_ops_bound_quiet_direct_sum");
  }
  // Each row's own guarantee: in the closed set and agreeing with that row's direct counts (direct_waiting iff any > 0).
  for (const o of orgs) {
    if (typeof o.guarantee !== "string" || !BACKLOG_OPS_QUIET_GUARANTEES.includes(o.guarantee) ||
        (o.guarantee === "observed_quiet_direct_waiting") !== rounds.some((k) => (o[k] as number) > 0))
      refuse("backlog_ops_bound_quiet_row_guarantee");
  }
  // The run's guarantee is the rows' weakest (admission-quiet.ts admissionQuietSummary), exactly.
  if (s.guarantee !== BACKLOG_OPS_QUIET_GUARANTEES[Math.max(...orgs.map((o) => BACKLOG_OPS_QUIET_GUARANTEES.indexOf(o.guarantee)))])
    refuse("backlog_ops_bound_quiet_row_combination");
}

/** The guarantees an admission-quiet summary may carry (admission-quiet.ts ADMISSION_QUIET_GUARANTEES); anything else refuses. */
export const BACKLOG_OPS_QUIET_GUARANTEES: readonly string[] = ["observed_quiet", "observed_quiet_settle", "observed_quiet_with_stale", "observed_quiet_direct_waiting"];

/**
 * marker-execute's bound admission-quiet-dry receipt (header, "Marker"), read from its downloaded artifact before any
 * credential, and re-checked for age right before the tool is spawned (`now` is the caller's fresh clock reading). It
 * must be this workflow's receipt of that run at this sha, the run's own scope, exit 0, gate quiet_observation, the
 * same stop deploy with the stop still in force after its reads (backlog_ops_bound_quiet_receipt; scope:
 * backlog_ops_bound_quiet_scope); verdict "pass" over exactly the scope's orgs (backlog_ops_bound_quiet_verdict); its
 * stop_at the stop readback's createdOn (backlog_ops_bound_quiet_stop_at); and its read3_end no older than
 * BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS and no more than BACKLOG_OPS_MARKER_QUIET_SKEW_MS ahead
 * (backlog_ops_bound_quiet_stale). A quiet that passed only as observed_quiet_direct_waiting (direct-path attempts credited
 * on a direct-fence attestation, admission-quiet.ts) must carry that attestation's deployment (summary.direct_fence:
 * backlog_ops_bound_quiet_direct_unattested), and `deployment` (the live deployment's id and digest, read back by the
 * caller right before the write) must be given (backlog_ops_bound_quiet_direct_no_readback) and equal to it
 * (backlog_ops_bound_quiet_direct_drift). No caller passes a deployment yet, so such a quiet is refused. Before that,
 * the guarantee and the direct-path counts must agree (checkQuietGuarantee). Returns read3_end.
 */
export function checkMarkerQuietReceipt(raw: string, expect: { sha: string; run: string; scope: string; scopeSize: number; stopDeployRun: string; stopAtMs: number },
  now: number, deployment: { id: string; digest: string } | null = null): number {
  let r: Record<string, any> | null;
  try { r = obj(JSON.parse(raw)); } catch { r = null; }
  if (!r || r.contract !== BACKLOG_OPS_RECEIPT_CONTRACT || r.mode !== "admission-quiet-dry" || r.sha !== expect.sha || r.run !== expect.run ||
      r.exitCode !== 0 || r.gate !== "quiet_observation" || r.stop_deploy_run !== expect.stopDeployRun || r.stop_in_force !== true ||
      r.stop_refused !== undefined)
    refuse("backlog_ops_bound_quiet_receipt");
  if (typeof r.scope !== "string" || !/^orgs_[0-9a-f]{32}$/u.test(r.scope) || r.scope !== expect.scope) refuse("backlog_ops_bound_quiet_scope");
  const s = obj(r.summary);
  if (!s || s.verdict !== "pass" || s.gate !== "quiet_observation" || !Number.isSafeInteger(expect.scopeSize) || expect.scopeSize < 1 ||
      s.orgs !== expect.scopeSize)
    refuse("backlog_ops_bound_quiet_verdict");
  if (!Number.isSafeInteger(s.stop_at) || !Number.isSafeInteger(expect.stopAtMs) || s.stop_at !== expect.stopAtMs) refuse("backlog_ops_bound_quiet_stop_at");
  checkQuietGuarantee(s);
  if (s.guarantee === "observed_quiet_direct_waiting") {
    const f = obj(s.direct_fence);
    if (!f || f.attested !== true || typeof f.deployment_id !== "string" || typeof f.deployment_digest_a !== "string" ||
        !/^d[0-9a-f]{32}$/u.test(f.deployment_digest_a) || typeof f.deployment_digest_b !== "string" || !/^d[0-9a-f]{32}$/u.test(f.deployment_digest_b))
      refuse("backlog_ops_bound_quiet_direct_unattested");
    if (deployment === null) refuse("backlog_ops_bound_quiet_direct_no_readback");
    if (f!.deployment_id !== deployment!.id || f!.deployment_digest_a.slice(1) + f!.deployment_digest_b.slice(1) !== deployment!.digest)
      refuse("backlog_ops_bound_quiet_direct_drift");
  }
  const end = s.read3_end;
  if (!Number.isSafeInteger(end) || end <= s.stop_at || !Number.isFinite(now) || now - end > BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS ||
      end - now > BACKLOG_OPS_MARKER_QUIET_SKEW_MS)
    refuse("backlog_ops_bound_quiet_stale");
  return end;
}

/** Parse the tool's last stdout line into a counts-only receipt (or a refused one). */
export function backlogOpsReceipt(d: BacklogOpsDispatch, run: string, exitCode: number, stdout: string, scope: string = BACKLOG_OPS_SCOPE_ALL,
  ledger: string = BACKLOG_OPS_LEDGER_NONE, noHeadParity: string = BACKLOG_OPS_NO_HEAD_PARITY_NONE): BacklogOpsReceipt {
  if (!SCOPE_ID.test(scope)) refuse("backlog_ops_scope");
  if (!LEDGER_ID.test(ledger)) refuse("backlog_ops_ledger_id");
  if (!NHP_ID.test(noHeadParity)) refuse("backlog_ops_no_head_parity_id");
  const lines = stdout.split("\n").map((l) => l.trim()).filter(Boolean);
  let summary: unknown = { refused: "no_summary" };
  const last = lines.at(-1);
  if (last !== undefined) {
    let parsed: unknown;
    try { parsed = JSON.parse(last); } catch { parsed = undefined; }
    summary = parsed === undefined ? { refused: "summary_unparsed" } : countsOnly(parsed);
  }
  // A run whose job IS a proof (verify-dry, or drain-execute with verify_after) succeeds only on an affirmative
  // verify.ok === true in the tool's summary. Anything else (no summary, an unparsed one, no verify field, ok false or
  // not a boolean) is a failed run whatever the child's exit code, and the receipt records that effective exit.
  // admission-quiet-dry is a proof too: green only on an affirmative summary.verdict "pass".
  const quiet = isAdmissionQuiet(d.mode);
  const proofRun = toolOf(d.mode) === "verify" || (d.verifyAfter === true && d.mode === "drain-execute") || quiet;
  const proven = quiet ? obj(summary)?.verdict === "pass" : obj(obj(summary)?.verify)?.ok === true;
  const effectiveExit = proofRun && !proven && exitCode === 0 ? 1 : exitCode;
  // Unset: no field at all, so the receipt is byte-identical to one from before Path B.
  return { contract: BACKLOG_OPS_RECEIPT_CONTRACT, mode: d.mode, sha: d.sha, run, scope, ledger,
    ...(noHeadParity !== BACKLOG_OPS_NO_HEAD_PARITY_NONE ? { no_head_parity: noHeadParity } : {}),
    // Only when on: a receipt without rematerialize is byte-identical to before.
    ...(d.rematerialize === true && toolOf(d.mode) === "drain" ? { rematerialize: true } : {}),
    // The post-drain proof's verdict, bound into the drain's own receipt: true only when the summary's verify.ok is.
    ...(d.verifyAfter === true && d.mode === "drain-execute" ? { verify_after: true as const, verified: proven } : {}),
    // The marker's bound pair (run ids, digits only), so its execute can require the same pair.
    ...(isMarker(d.mode) && d.backfillRun && d.fullBackfillRun ? { bound_runs: { backfill: d.backfillRun, full: d.fullBackfillRun } } : {}),
    ...(bindsStopDeploy(d.mode) && d.stopDeployRun !== undefined && RUN_ID.test(d.stopDeployRun) ? { stop_deploy_run: d.stopDeployRun } : {}),
    // marker-execute: the quiet observation it bound (header, "Marker").
    ...(d.mode === "marker-execute" && d.quietRun !== undefined && RUN_ID.test(d.quietRun) ? { quiet_run: d.quietRun } : {}),
    ...(quiet ? { gate: "quiet_observation" as const } : {}), exitCode: effectiveExit, summary };
}

const obj = (v: unknown): Record<string, any> | null => (v && typeof v === "object" && !Array.isArray(v) ? v as Record<string, any> : null);

/**
 * A bound run's receipt, read from its downloaded artifact. It must name that run, this commit and the expected mode,
 * have exited 0, carry the execute's org scope (a bound backfill or export may also be unscoped; a receipt without a
 * scope is unscoped), and (per tool) pass its readiness check. `exact`: the scope must match exactly, never widened
 * from `all`: the drain's BACKFILL and FULL (an unscoped backfill, e.g. an all-orgs pre-warm, proves nothing about a
 * scoped org's admission stop or freshness, so it must never satisfy a scoped drain).
 */
export type BacklogOpsBindingKind = "dry" | "backfill" | "full" | "export";
export function checkBoundReceipt(raw: string, expect: { mode: BacklogOpsMode; sha: string; run: string; scope?: string; kind?: BacklogOpsBindingKind; exact?: boolean; ledger?: string;
  noHeadParity?: string; boundRuns?: { backfill: string; full: string }; rematerialize?: boolean; markerScopeSize?: number }): void {
  // A presence or admission-quiet receipt never feeds an execute (they bind nothing and nothing binds them).
  if (toolOf(expect.mode) === "presence") refuse("backlog_ops_bound_presence_receipt");
  if (toolOf(expect.mode) === "admission") refuse("backlog_ops_bound_admission_receipt");
  let r: Record<string, any> | null;
  try { r = obj(JSON.parse(raw)); } catch { r = null; }
  if (!r || r.contract !== BACKLOG_OPS_RECEIPT_CONTRACT || r.mode !== expect.mode || r.sha !== expect.sha ||
      r.run !== expect.run || r.exitCode !== 0)
    refuse(`backlog_ops_bound_${toolOf(expect.mode)}_receipt`);
  const want = expect.scope ?? BACKLOG_OPS_SCOPE_ALL;
  const got = r.scope === undefined ? BACKLOG_OPS_SCOPE_ALL : r.scope;
  if (typeof got !== "string" || !SCOPE_ID.test(got) || !SCOPE_ID.test(want) ||
      (got !== want && (expect.exact === true || !(expect.kind !== "dry" && expect.kind !== undefined && got === BACKLOG_OPS_SCOPE_ALL))))
    refuse(`backlog_ops_bound_${toolOf(expect.mode)}_scope`);
  // The ledger target (only where the caller binds it: a ledger tool binding a ledger tool). A receipt from before the
  // field had no ledger bucket (`none`).
  if (expect.ledger !== undefined) {
    const gotLedger = r.ledger === undefined ? BACKLOG_OPS_LEDGER_NONE : r.ledger;
    if (typeof gotLedger !== "string" || !LEDGER_ID.test(gotLedger) || !LEDGER_ID.test(expect.ledger) || gotLedger !== expect.ledger)
      refuse(`backlog_ops_bound_${toolOf(expect.mode)}_ledger`);
  }
  // Path B's id (only where the caller binds it: an export-execute's DRY, a drain-execute's EXPORT). A receipt without
  // the field had the allow-list unset (`none`).
  if (expect.noHeadParity !== undefined) {
    const gotNhp = r.no_head_parity === undefined ? BACKLOG_OPS_NO_HEAD_PARITY_NONE : r.no_head_parity;
    if (typeof gotNhp !== "string" || !NHP_ID.test(gotNhp) || !NHP_ID.test(expect.noHeadParity) || gotNhp !== expect.noHeadParity)
      refuse(`backlog_ops_bound_${expect.kind ?? "dry"}_no_head_parity`);
  }
  // The rematerialize setting (only where the caller binds it: a drain-execute's DRY). A receipt without the field had
  // it off.
  if (expect.rematerialize !== undefined && (r.rematerialize === true) !== expect.rematerialize)
    refuse(`backlog_ops_bound_${expect.kind ?? "dry"}_rematerialize`);
  const s = obj(r.summary);
  if (!s || s.refused !== undefined) refuse(`backlog_ops_bound_${toolOf(expect.mode)}_refused`);
  const wantMode = isExecute(expect.mode) ? "execute" : "dry_run";
  if (s.mode !== wantMode) refuse(`backlog_ops_bound_${toolOf(expect.mode)}_receipt`);
  const tool = toolOf(expect.mode);
  if (tool === "backfill") {
    const sec = obj(s.sections);
    if (!sec) refuse("backlog_ops_backfill_incomplete");
    if (isRefresh(expect.mode)) {
      // A refresh (receipt mode backfill-refresh-*, checked above): fences and ownership complete, revisions NOT RUN.
      if (sec.fences !== "complete" || sec.ownership !== "complete") refuse("backlog_ops_backfill_incomplete");
      if (sec.revisions !== "not_run") refuse("backlog_ops_backfill_sections");
    } else if (["fences", "ownership", "revisions"].some((k) => sec[k] !== "complete")) {
      // Every other backfill receipt: all three complete.
      refuse("backlog_ops_backfill_incomplete");
    }
    if (isCatchup(expect.mode)) {
      // A catch-up: failed 0 in every section, and its t recorded (checked against the gate's by the credential step).
      if (["fences", "ownership", "revisions"].some((k) => obj(s[k])?.failed !== 0)) refuse("backlog_ops_backfill_incomplete");
      if (!Number.isSafeInteger(s.revisions_since_ms) || s.revisions_since_ms < 1) refuse("backlog_ops_backfill_since");
    } else if (s.revisions_since_ms !== undefined) {
      // Every other backfill read every revision: a since-filtered summary never stands in for one.
      refuse("backlog_ops_backfill_since");
    }
  }
  if (tool === "export") {
    const orgs = obj(s.orgs);
    if (s.failed !== 0 || s.fence_late !== 0 || !orgs || orgs.incomplete !== 0) refuse("backlog_ops_export_not_ready");
  }
  if (tool === "drain") {
    if (typeof s.listed !== "number") refuse("backlog_ops_bound_drain_receipt");
  }
  if (tool === "marker") {
    // A marker-dry proves exactly the expected scope and SQL path.
    if (expect.markerScopeSize !== undefined) {
      const results = obj(s.org_results);
      const lane = expect.boundRuns === undefined ? "empty" : "unchanged";
      if (s.orgs !== expect.markerScopeSize || s.sql !== lane || !results || Object.keys(results).length !== s.orgs)
        refuse("backlog_ops_marker_not_ready");
      let ready = 0, present = 0;
      for (let i = 0; i < s.orgs; i++) {
        const result = obj(results[`org_${i}`]);
        if (!result || Object.keys(result).length !== 1) refuse("backlog_ops_marker_not_ready");
        if (result.verdict === "ready") ready++;
        else if (result.verdict === "present") present++;
        else refuse("backlog_ops_marker_not_ready");
      }
      if (ready !== s.orgs_ready || present !== s.orgs_present || (expect.boundRuns === undefined && r.bound_runs !== undefined))
        refuse("backlog_ops_marker_not_ready");
    }
    // The buffered execute and its dry must bind the same catch-up and FULL.
    if (expect.boundRuns !== undefined) {
      const b = obj(r.bound_runs);
      if (!b || Object.keys(b).length !== 2 || b.backfill !== expect.boundRuns.backfill || b.full !== expect.boundRuns.full)
        refuse("backlog_ops_marker_dry_bindings");
    }
    // Only a marker-execute binds one (its DRY): every org ready or already present, none refused, the stop absent.
    if (!Number.isSafeInteger(s.orgs) || s.orgs < 1 || s.orgs_refused !== 0 || s.stop !== "absent" || s.orgs_written !== 0 ||
        s.orgs_ready + s.orgs_present !== s.orgs)
      refuse("backlog_ops_marker_not_ready");
  }
}

/**
 * Which earlier runs an execute (or a catch-up dry) binds, with the mode each must have been. An execute's DRY is its
 * own dry mode (a refresh's is backfill-refresh-dry, a catch-up's backfill-catchup-dry). The drain's BACKFILL is a
 * backfill-refresh-execute or (`altMode`) a backfill-catchup-execute exactly when FULL is given; FULL, like
 * export-execute's BACKFILL, is always a full backfill-execute.
 */
export interface BacklogOpsBinding { run: string; mode: BacklogOpsMode; kind: BacklogOpsBindingKind; altMode?: BacklogOpsMode }
export function backlogOpsBindings(d: BacklogOpsDispatch): BacklogOpsBinding[] {
  const tool = toolOf(d.mode), out: BacklogOpsBinding[] = [];
  if (tool === "presence" || tool === "admission") {
    if (d.dryRun || d.backfillRun || d.exportRun || d.fullBackfillRun) refuse("backlog_ops_bindings");
    return out;
  }
  // Re-checked (backlogOpsDispatch already refuses it), so a hand-built dispatch cannot bind FULL anywhere else.
  if (isCatchup(d.mode) ? !d.fullBackfillRun : isMarker(d.mode) ? (d.fullBackfillRun === null) !== (d.backfillRun === null)
    : d.fullBackfillRun && (d.mode !== "drain-execute" || !d.backfillRun)) refuse("backlog_ops_full_backfill_run");
  if (d.dryRun) out.push({ run: d.dryRun, mode: dryModeOf(d.mode), kind: "dry" });
  // The marker's BACKFILL is a catch-up, and only a catch-up.
  if (d.backfillRun && isMarker(d.mode)) out.push({ run: d.backfillRun, mode: "backfill-catchup-execute", kind: "backfill" });
  else if (d.backfillRun) out.push(d.fullBackfillRun
    ? { run: d.backfillRun, mode: "backfill-refresh-execute", altMode: "backfill-catchup-execute", kind: "backfill" }
    : { run: d.backfillRun, mode: "backfill-execute", kind: "backfill" });
  if (d.fullBackfillRun) out.push({ run: d.fullBackfillRun, mode: "backfill-execute", kind: "full" });
  if (d.exportRun) out.push({ run: d.exportRun, mode: "export-execute", kind: "export" });
  return out;
}

/**
 * The input fingerprints of FULL and of the refresh (the drain's BACKFILL): every field present in both as a
 * non-negative safe integer, and equal. Anything else (a field missing, null or not a safe integer, a receipt without
 * a fingerprint at all, or any difference) refuses backlog_ops_backfill_stale: a revision, ownership or owned-slot row
 * changed after the full run began, which the refresh did not re-read, or it cannot be shown that none did. Both
 * fingerprints come from the same database and the same commit, under 24 h apart (hashtext is not a cross-version
 * contract). Called after checkBoundReceipt has accepted both receipts; also refuses unless both have one scope.
 */
export function checkRefreshFingerprint(fullRaw: string, refreshRaw: string): void {
  const read = (raw: string) => {
    let r: Record<string, any> | null;
    try { r = obj(JSON.parse(raw)); } catch { r = null; }
    const f = obj(obj(r?.summary)?.fingerprint);
    if (!r || !f || !BACKLOG_OPS_FINGERPRINT_FIELDS.every((k) => Number.isSafeInteger(f[k]) && f[k] >= 0))
      refuse("backlog_ops_backfill_stale");
    return { scope: r.scope === undefined ? BACKLOG_OPS_SCOPE_ALL : r.scope, f };
  };
  const full = read(fullRaw), refresh = read(refreshRaw);
  // Fingerprints are comparable only over the same scope.
  if (full.scope !== refresh.scope) refuse("backlog_ops_bound_full_scope");
  if (BACKLOG_OPS_FINGERPRINT_FIELDS.some((k) => full.f[k] !== refresh.f[k])) refuse("backlog_ops_backfill_stale");
}

/** The run-name the workflow gives every dispatch: the gate reads a bound run's mode back from it. */
export const backlogOpsRunName = (mode: string, sha: string) => `backlog ops ${mode} ${sha}`;

/** AssumeRoleWithWebIdentity (unsigned STS call) response: the three credential fields, or a refusal. */
export function parseStsCredentials(xml: string): { accessKeyId: string; secretAccessKey: string; sessionToken: string; expiration: string } {
  const pick = (tag: string) => {
    const m = new RegExp(`<${tag}>([^<]{1,4096})</${tag}>`, "u").exec(xml);
    return m ? m[1]! : "";
  };
  const accessKeyId = pick("AccessKeyId"), secretAccessKey = pick("SecretAccessKey"), sessionToken = pick("SessionToken"), expiration = pick("Expiration");
  if (!/^ASIA[A-Z0-9]{12,124}$/u.test(accessKeyId) || !secretAccessKey || !sessionToken || !expiration) refuse("backlog_ops_sts_response");
  return { accessKeyId, secretAccessKey, sessionToken, expiration };
}

/** The session must be valid now and for at least BACKLOG_OPS_MIN_SESSION_REMAINING_MS more. */
export function checkStsExpiration(expiration: string, now = Date.now()): void {
  const at = Date.parse(expiration);
  if (!/^\d{4}-\d{2}-\d{2}T/u.test(expiration) || !Number.isFinite(at) || at - now < BACKLOG_OPS_MIN_SESSION_REMAINING_MS)
    refuse("backlog_ops_sts_expiration");
}

/** A role session name that names the run, never a person or tenant. */
export const backlogOpsSessionName = (mode: BacklogOpsMode, run: string) =>
  `backlog-ops-${mode}-${run}`.slice(0, 64);
