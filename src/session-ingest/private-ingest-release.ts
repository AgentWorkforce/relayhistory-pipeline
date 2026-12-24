/**
 * CI-only production release contract for 96bulls-session-ingest.
 *
 * The desired profile is tracked in the repository. The workflow materializes it into the
 * gitignored Alchemy input path, but no workflow input is allowed to alter the profile. The
 * custody shadow preparation and three rollout states are explicit: shadow in drain,
 * frozen custody in drain, the synchronous frozen-receipt bridge in drain, then async on.
 *
 * Generation overlap (docs/design/zero-503-schema-windows.md section 3.2) is a second, orthogonal axis
 * and is dormant unless PRIVATE_INGEST_OVERLAP names a reviewed G -> H pair. With a reviewed pair the
 * only generation sequence is G -> G+H -> H (rollback G+H -> G), each as its own reviewed deploy of the
 * tracked profile, with the rollout phase held fixed. Every base phase, step-0-shadow included, has a
 * `<phase>-overlap` twin. With the constant null every plan, confirmation, readback and transition is
 * byte-identical to the no-overlap contract.
 */
import { createHash } from "node:crypto";
import { custodyEvidenceConfirmationSuffix } from "./private-ingest-custody-evidence.ts";
import {
  ADMISSION_QUEUE,
  COMPATIBILITY_DATE,
  COMPATIBILITY_FLAGS,
  FANOUT_QUEUE,
  SESSION_INGEST_WORKER,
  S3_ACCESS_KEY_SECRET,
  S3_SECRET_KEY_SECRET,
  SIGNING_KEY_SECRET,
  resolvedAsyncAdmission,
  sessionIngestVars,
  type SessionIngestInputs,
} from "../../stacks/cloudflare/session-ingest.ts";
import type { CloudflareStageInputs } from "../../stacks/cloudflare/alchemy.cloudflare.run.ts";

export const PRIVATE_INGEST_RELEASE = {
  repository: "AgentWorkforce/relayhistory-pipeline",
  repositoryId: "1437714333",
  releaseActorGithubUserId: 1724137,
  environment: "private-ingest-production",
  workflow: ".github/workflows/deploy-private-ingest-worker.yml",
  accountId: "f7232cb80f6fab86a95426302af243e4",
  worker: SESSION_INGEST_WORKER,
  relayhistoryWorker: "relayhistory-api",
  approval: {
    by: "Khaliq Gant",
    directDate: "2026-11-11",
    quote: "authorized to do step 1,2,4",
  },
} as const;

export type PrivateIngestBasePhase =
  | "baseline-drain"
  | "step-0-shadow"
  | "step-1-custody"
  | "step-2-frozen-receipt"
  | "step-4-async-on";

/** `<phase>-overlap` is the same rollout phase with the Worker accepting exactly {G, H}. */
export type PrivateIngestReleasePhase = PrivateIngestBasePhase | `${PrivateIngestBasePhase}-overlap`;

/** A reviewed generation overlap: the Worker currently bound to `from` (G) may also accept `to` (H). */
export interface PrivateIngestOverlap {
  readonly from: string;
  readonly to: string;
}

/**
 * The generation half of the contract: the reviewed expected generation and the reviewed overlap
 * pair, if any. Production always uses PRIVATE_INGEST_GENERATION_CONTRACT; the parameter exists so
 * tests can exercise a non-dormant pair without editing the reviewed constants.
 */
export interface PrivateIngestGenerationContract {
  readonly generation: string;
  readonly overlap: PrivateIngestOverlap | null;
}

export function privateIngestRefuse(code: string): never {
  throw Object.assign(new Error(code), { code });
}

const HEX64 = /^[0-9a-f]{64}$/u;

/**
 * `profileOverlap` is the tracked profile's overlapGeneration (undefined when absent). Only when it is
 * present does the deploy confirmation grow ` OVERLAP <H>`, so Khaliq types the generation he is
 * adding to the live Worker. Absent, the confirmation is unchanged.
 */
export function privateIngestReleaseInputs(env: Record<string, string | undefined>, profileOverlap?: unknown) {
  const mode = env.PRIVATE_INGEST_RELEASE_MODE,
    sha = env.PRIVATE_INGEST_RELEASE_SHA,
    planRun = env.PRIVATE_INGEST_RELEASE_PLAN_RUN ?? "",
    confirmation = env.PRIVATE_INGEST_RELEASE_CONFIRMATION ?? "";
  if ((mode !== "plan" && mode !== "deploy") || !/^[0-9a-f]{40}$/u.test(sha ?? ""))
    privateIngestRefuse("private_ingest_release_inputs");
  if (mode === "plan" && (confirmation || planRun))
    privateIngestRefuse("private_ingest_release_plan_confirmation");
  if (profileOverlap !== undefined && (typeof profileOverlap !== "string" || !HEX64.test(profileOverlap)))
    privateIngestRefuse("private_ingest_release_overlap");
  const overlapSuffix = profileOverlap === undefined ? "" : ` OVERLAP ${profileOverlap}`;
  if (mode === "deploy" && (!/^[1-9][0-9]*$/u.test(planRun) ||
      (confirmation !== `DEPLOY ${PRIVATE_INGEST_RELEASE.worker} ${sha} PLAN ${planRun}${overlapSuffix}` &&
       confirmation !== `DEPLOY ${PRIVATE_INGEST_RELEASE.worker} ${sha} PLAN ${planRun}${custodyEvidenceConfirmationSuffix()}${overlapSuffix}`)))
    privateIngestRefuse("private_ingest_release_confirmation");
  return { mode, sha: sha!, planRun, confirmation } as const;
}

const COMMON_PROFILE = {
  acceptanceMode: "buffered",
  accountId: PRIVATE_INGEST_RELEASE.accountId,
  expectedGeneration: "6d6890ecf5631132b8fcead6f555fb1c5a5c3430a5dd8de79f0f2ad5ffa7a0e4",
  hyperdriveId: "0fcc0265e96f43a39976b5aa4263f4a6",
  secretsStoreId: "59e0dcc52f0a4bd7863730548299fb2f",
  maxPerUser: 4,
  maxPerOrg: 32,
  inlineMaxSessions: 0,
  replicaMode: "off",
  claimLockBusy: "on",
} as const;

/**
 * Reviewed generation overlap pair, pinned in source like expectedGeneration. null means the
 * contract is dormant: any tracked overlapGeneration is refused and a live INGEST_ACCEPT_GENERATIONS
 * binding is refused as undeclared.
 *
 * Trade-off: pinning both generations means opening, finishing or abandoning a window costs a reviewed
 * source change, not a workflow input, and a stale pair can block a later window until it is edited.
 * That cost is deliberate. The Worker's accept set is the trust boundary for which schema
 * generation receives writes, so it gets the same review as expectedGeneration. No dispatch input,
 * environment variable or live value can widen it.
 *
 * Lifecycle: (1) set {from: G, to: H} while COMMON_PROFILE.expectedGeneration is G; (2) after PASS
 * at H and the rebind, move expectedGeneration to H and keep the pair for the G+H -> H deploy; (3) set
 * this back to null once the live Worker reads back exactly {H}.
 *
 * Post-apply recovery (2026-11-13, docs/design/zero-503-schema-windows.md section 3.2): readiness is
 * already PASS at H = 52a3f2f0... (guarded apply run 43471961540 at 1b2f5bca, release target
 * upstream:20261105047000 at eac3e98b) while the Worker, the lazy policy and the admission rows are
 * still at G = 7db65adb... and no window was opened, so buffered uploads failed closed. The guarded
 * recovery deployed G+H at the unchanged rollout phase, then rebind run 43485447067 moved the policy
 * and all 1043 admission rows to H; readback run 43485770890 proved marker, policy and admissions at H.
 * This is lifecycle step (2): deploy H-only at the same baseline phase while retaining the reviewed
 * pair solely to authorize the G+H -> H transition. Step (3) removes the pair in a later reviewed
 * source change after the live Worker reads back exactly H.
 *
 * Post-apply recovery (2026-11-16): guarded apply run 43898859679 at 6a430915 (release target
 * 96bulls:0005, nothing held) moved readiness to PASS at H = 8a7cf72a... while the Worker, the lazy
 * policy and the admission rows are still at G = 52a3f2f0... with no window open. Lifecycle step (1)
 * again: the pair is now {G, H} (the 11-13 pair's step (3) had not yet removed it), the tracked
 * profile carries overlapGeneration H and expectedGeneration stays G; deploy G+H, then rebind G -> H.
 * Done: G+H deploy 43905867111 and rebind 43906084961 moved the policy and all 1050 admission rows to
 * H. This is lifecycle step (2): deploy H-only at the same baseline phase while retaining the pair
 * solely to authorize the G+H -> H transition; step (3) sets it to null after the live Worker reads
 * back exactly H. Done: the H-only deploy read back exactly H, so lifecycle step (3) returns the
 * contract to dormant (null).
 *
 * Planned release of 062010 (per-origin claim fence), step (1) of the required order: Worker G+H before
 * the window opens (runbooks/guarded-session-schema-release.md "Buffered ingest: required order").
 * G = 8a7cf72a... is the live policy/expected generation; H = 3eef01d7... is the release
 * targetGeneration (`bun src/hoopdb/migrate.ts --generation` at f905699c, last step 20261105062010).
 * The tracked profile carries overlapGeneration H and expectedGeneration stays G; deploy G+H, then
 * open the window, apply, rebind G -> H.
 * Done: the G+H deploy, the guarded apply of 062010 and rebind run 43944063000 (2026-11-16 19:54:34Z)
 * moved the policy and all admission rows to H. This is lifecycle step (2) (step 6 of the required
 * order): deploy H-only at the same baseline phase while retaining the pair solely to authorize the
 * G+H -> H transition; step (3) sets it to null after the live Worker reads back exactly H.
 * Done: the H-only deploy 43951438815 (2026-11-16 20:37Z) read back exactly H, so lifecycle step (3)
 * returns the contract to dormant (null).
 *
 * Planned release through upstream step 062220, step (1) of the required order: Worker G+H before the
 * window opens (runbooks/guarded-session-schema-release.md "Buffered ingest: required order").
 * G = 3eef01d7... is the live policy/expected generation; H = 778af686... is the release
 * targetGeneration (`bun src/hoopdb/migrate.ts --generation` at b3594f11, last step 20261105062220).
 * The tracked profile carries overlapGeneration H and expectedGeneration stays G; deploy G+H, then
 * open the window, apply, rebind G -> H. The pair returns to null after the H-only deploy reads back
 * exactly H.
 * Done: the G+H deploy, the guarded apply through 062220 and rebind run 45547604573 (2026-11-25
 * 04:33:35Z) moved the policy and all admission rows to H. This is lifecycle step (2) (step 6 of the
 * required order): deploy H-only at the same baseline phase while retaining the pair solely to authorize
 * the G+H -> H transition; step (3) sets it to null after the live Worker reads back exactly H.
 * Done: the H-only deploy (plan 45938486616, deploy 45938773082 at 8dd6775f, READBACK_PASS baseline-drain)
 * read back exactly 778af686..., so lifecycle step (3) returns the contract to dormant (null). This is P0 of
 * the Nov 27 combined window (docs/release/062300-062320-combined-window.md).
 *
 * Planned Nov 27 combined window (062300 -> 062320 -> 062330 -> 062340 -> 062350), step (1) of the
 * required order: Worker G+H before the window opens. G = 778af686... is the live policy/expected
 * generation; H = 756520cd... is `bun src/hoopdb/migrate.ts --generation` at the frozen combined head
 * (review/sessions-authority-evidence-friday-combined @ 0a786be5). Deploy G+H, open the window, apply,
 * rebind G -> H, then H-only, then null.
 * Done: the G+H deploy 46067726761 (version 8f2ee6b4), the guarded apply through 062350 (46074146043)
 * and rebind 46074985564 (2026-11-27 22:11:26Z, 1294/1294 admission rows) moved the policy and marker
 * to H. This is lifecycle step (2): deploy H-only at the same baseline phase while retaining the pair
 * solely to authorize the G+H -> H transition; step (3) sets it to null after the live Worker reads
 * back exactly H. Done: the H-only deploy (plan 46082562988, deploy 46082684170 at 1b0bf2cf, READBACK_PASS
 * baseline-drain, version 4e771fe6) read back exactly 756520cd..., so lifecycle step (3) returns the contract
 * to dormant (null).
 *
 * December 7 schema window, step (1): keep the live baseline phase at G and add H to the tracked
 * accept set before opening the overlap window. H covers transcript-search relevance, buffered GC
 * native-key lookup, and the five Azure publication migrations on the full main tree.
 * Done: the G+H deploy at 0b5f897f (baseline-drain-overlap), the guarded apply and the rebind made H =
 * 7d7a395f... live on 2026-12-07 at 09:35Z: the marker is PASS at H, the lazy policy is at H, every
 * admission row is rebound to H and the window is closed. This is lifecycle step (2) (step 6 of the
 * required order): deploy H-only at the same baseline phase while retaining the pair solely to
 * authorize the G+H -> H transition. The pair cannot be null yet: a dormant contract refuses the live
 * {G, H} accept set as private_ingest_live_undeclared_overlap. The next reviewed source change replaces
 * it only after the live Worker reads back exactly H.
 *
 * Next guarded schema release (H -> H2), step (1) of the required order: Worker H+H2 before the window
 * opens. `from` is H = 7d7a395f..., the live policy/expected generation; `to` is H2 = 6d6890ec..., i.e.
 * `bun src/hoopdb/migrate.ts --generation` at landing stack L18 736cc681 (eight pending steps:
 * 20261206194818, 20261206200000, 20261206210000, 20261206211000, 20261206212000, 20261206213000,
 * 20261208000000 and 20261208010000).
 * This pair also retires the December 7 pair {756520cd..., 7d7a395f...} (lifecycle step (3) of that
 * window, with no separate dormant commit). It is deployable only once the H-only deploy has read back
 * exactly 7d7a395f...: a Worker still accepting {756520cd..., 7d7a395f...} is refused
 * private_ingest_live_phase. The tracked profile carries overlapGeneration H2 and expectedGeneration stays
 * at 7d7a395f...; deploy H+H2, then open the window, apply, rebind H -> H2, H2-only, then null.
 * Re-pin before the H+H2 deploy if the release target moves again (a later migration changes H2): `to` here and overlapGeneration in config/cloudflare/private-ingest-production.json, one line each;
 * the tests derive H2 from the tracked profile. After the H+H2 deploy a re-pin needs the H+H2 -> H rollback
 * deploy first, because a {7d7a395f..., H2'} contract does not admit a live {7d7a395f..., H2} Worker.
 * Done: the H+H2 deploy at 93f2b2df (baseline-drain-overlap, 2026-12-08 00:05Z), the guarded apply
 * (PASS at H2 00:38:50Z) and the rebind (1325/1325 at H2, window closed) made H2 = 6d6890ec... live. This
 * is lifecycle step (2) of the H -> H2 window: deploy H2-only at the same baseline phase while keeping
 * the pair solely to authorize the H+H2 -> H2 transition (a dormant contract would refuse the live
 * {H, H2} accept set). The next reviewed source change sets the pair for the following window, or null,
 * only after the live Worker reads back exactly H2.
 * Lifecycle step (3): the H2-only deploy read back exactly H2, so the pair is retired and the contract is
 * dormant at H2. A live {H, H2} Worker is refused as an undeclared overlap and an overlap-declaring
 * profile as unreviewed; the next window declares its own reviewed {H2, H3} pair.
 */
export const PRIVATE_INGEST_OVERLAP: PrivateIngestOverlap | null = null;

export const PRIVATE_INGEST_GENERATION_CONTRACT: PrivateIngestGenerationContract = {
  generation: COMMON_PROFILE.expectedGeneration,
  overlap: PRIVATE_INGEST_OVERLAP,
};

function checkedContract(contract: PrivateIngestGenerationContract): PrivateIngestGenerationContract {
  const overlap = contract.overlap;
  if (!HEX64.test(contract.generation) || (overlap !== null && (!HEX64.test(overlap.from) ||
      !HEX64.test(overlap.to) || overlap.from === overlap.to ||
      (contract.generation !== overlap.from && contract.generation !== overlap.to))))
    privateIngestRefuse("private_ingest_overlap_contract");
  return contract;
}

/** Shape checks that need no contract; run first so each refusal stays distinct. */
function overlapShape(profile: Record<string, unknown>): string | undefined {
  const value = profile.overlapGeneration;
  if (value === undefined) return undefined;
  if (typeof value !== "string" || !HEX64.test(value))
    privateIngestRefuse("private_ingest_profile_overlap_malformed");
  if (value === profile.expectedGeneration) privateIngestRefuse("private_ingest_profile_overlap_equal");
  if (profile.acceptanceMode !== "buffered") privateIngestRefuse("private_ingest_profile_overlap_mode");
  return value;
}

/**
 * Decision 0005 cutover controls. They ride on whatever rollout phase is live and never select one:
 *   s3FenceMirror             "on" only (omit for off): INGEST_S3_FENCE_MIRROR, the fence-authority marker's
 *                             controlMirror precondition.
 *   httpAdmissionStoppedOrgs  a non-empty list of distinct lowercase org UUIDs (omit for none):
 *                             INGEST_HTTP_ADMISSION_STOPPED_ORGS, the marker's workerHttpAdmission "off" precondition.
 *   httpAdmissionStoppedByMarker  true only (omit for off): a valid per-org marker carries the Worker's HTTP stop.
 *   legacyAdmissionStoppedAll true or false (omit for off): stop legacy uploads after fleet cutover.
 *                             Explicit false permits a separately approved rollback without deleting a binding.
 *   claimTimeoutBusy          "on" only (omit for off): INGEST_CLAIM_TIMEOUT_BUSY, a 57014 claim timeout answers the
 *                             429 ClaimLockBusy (deliver.ts).
 *   bufferLockBusy            "on" only (omit for off): INGEST_BUFFER_LOCK_BUSY, a buffer_intent / buffer_receipt lock
 *                             wait (55P03/40P01) answers the 429 BufferLockBusy (deliver.ts). Buffered only; the
 *                             release profile is always buffered (COMMON_PROFILE).
 *   bufferLockRetry           "on" only (omit for off): INGEST_BUFFER_LOCK_RETRY, one jittered retry of that buffer
 *                             stage before it answers (deliver.ts bufferLedgerStage). Independent of bufferLockBusy.
 *   claimLockWaitMs           an integer 25..2000 (omit for the role default): INGEST_CLAIM_LOCK_WAIT_MS, the claim's
 *                             transaction-local lock wait (ledger-sql.ts inClaimLockWait). 2026-11-16 customer
 *                             incident: a deploy may add or change both, like the other cutover controls, so
 *                             they live here and not in COMMON_PROFILE (a COMMON_PROFILE change can never match the
 *                             live version it replaces, private_ingest_live_phase).
 *   lockRetryBudgetMs         an integer 5050..10000 (omit for off): INGEST_LOCK_RETRY_BUDGET_MS, the per-delivery
 *                             budget of the bounded buffered lock retry (deliver.ts withLockRetry; the range is
 *                             deliver.ts LOCK_RETRY_BUDGET_MS_MIN..MAX, the Worker's startup refusal rule). Like
 *                             claimLockWaitMs it has no operator unbind: removing it refuses native_binding_target.
 *   originClaimFence          "on" only (omit for off): INGEST_ORIGIN_CLAIM_FENCE, buffered claim/stage/commit through
 *                             the 20261105062010 origin-scoped entry points (docs/design/per-origin-claim-fence.md).
 *   turnFenceRegister         "on" only (omit for off): INGEST_TURN_FENCE_REGISTER, exact-session privacy
 *                             registration and the registered-v1 capability/receipt contract.
 *   advertisedMaxRecords      an integer 1..500 (omit for the default 500): INGEST_ADVERTISED_MAX_RECORDS, the
 *                             maxRecords the Worker publishes (advertised-limits.ts). Advertising only; acceptance
 *                             stays 500, so no persisted batch is refused when it is lowered.
 *   inflightLease             "observe" or "on" (omit for off): INGEST_INFLIGHT_LEASE, the per-isolate in-flight lease
 *                             on the HTTP sync path (inflight-lease.ts). observe refuses nothing; on answers an
 *                             overlapping same-tenant delivery batch 429 delivery_busy before any ledger call
 *                             (turns batches are tracked, never refused).
 * Removing a rendered cutover var is a binding deletion in the plan, which the operator admits only through its
 * reviewed delete allowlist (scripts/private-ingest-operator.ts). Of these controls that covers bufferLockBusy,
 * advertisedMaxRecords and inflightLease, each under its own conditions; every other one (bufferLockRetry,
 * claimTimeoutBusy, claimLockWaitMs and lockRetryBudgetMs included) refuses native_binding_target when removed.
 * These controls are never tracked in config/cloudflare/private-ingest-production.json (public repository): CI supplies them
 * from the protected environment's variables (privateIngestCutoverFromEnv), as it supplies kmsKeyArn.
 */
export const PRIVATE_INGEST_CUTOVER_KEYS = ["s3FenceMirror", "httpAdmissionStoppedOrgs", "httpAdmissionStoppedByMarker", "legacyAdmissionStoppedAll", "claimTimeoutBusy", "bufferLockBusy", "bufferLockRetry", "claimLockWaitMs", "lockRetryBudgetMs", "originClaimFence", "turnFenceRegister", "advertisedMaxRecords", "inflightLease"] as const;
export type PrivateIngestCutover = {
  s3FenceMirror?: "on"; httpAdmissionStoppedOrgs?: string[]; claimTimeoutBusy?: "on"; bufferLockBusy?: "on"; bufferLockRetry?: "on";
  claimLockWaitMs?: number; lockRetryBudgetMs?: number; originClaimFence?: "on"; turnFenceRegister?: "on"; advertisedMaxRecords?: number;
  inflightLease?: "observe" | "on";
  httpAdmissionStoppedByMarker?: true;
  legacyAdmissionStoppedAll?: boolean;
};
const inflightLeaseOk = (v: unknown): v is "observe" | "on" => v === "observe" || v === "on";
const ADVERTISED_DIGITS = /^[1-9][0-9]{0,2}$/u;
const advertisedOk = (n: unknown): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 1 && n <= 500;
const CLAIM_LOCK_WAIT_DIGITS = /^[0-9]{2,4}$/u;
const claimLockWaitOk = (ms: unknown): ms is number =>
  typeof ms === "number" && Number.isSafeInteger(ms) && ms >= 25 && ms <= 2000;
/** INGEST_LOCK_RETRY_BUDGET_MS: the Worker's admitted range (deliver.ts LOCK_RETRY_BUDGET_MS_MIN / _MAX, pinned equal in tests). */
export const LOCK_RETRY_BUDGET_RANGE = Object.freeze({ min: 5_050, max: 10_000 });
const LOCK_RETRY_BUDGET_DIGITS = /^[1-9][0-9]{3,4}$/u;
const lockRetryBudgetOk = (ms: unknown): ms is number =>
  typeof ms === "number" && Number.isSafeInteger(ms) && ms >= LOCK_RETRY_BUDGET_RANGE.min && ms <= LOCK_RETRY_BUDGET_RANGE.max;
const STOPPED_ORG = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;

function checkedCutover(profile: Record<string, unknown>, live = false): PrivateIngestCutover {
  const mirror = profile.s3FenceMirror, orgs = profile.httpAdmissionStoppedOrgs;
  const stoppedByMarker = profile.httpAdmissionStoppedByMarker, stoppedAll = profile.legacyAdmissionStoppedAll;
  const timeoutBusy = profile.claimTimeoutBusy, lockWait = profile.claimLockWaitMs, originFence = profile.originClaimFence;
  const turnFenceRegister = profile.turnFenceRegister, retryBudget = profile.lockRetryBudgetMs;
  const bufferBusy = profile.bufferLockBusy, bufferRetry = profile.bufferLockRetry;
  const advertised = profile.advertisedMaxRecords;
  const inflight = profile.inflightLease;
  if (inflight !== undefined && !inflightLeaseOk(inflight))
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_inflight_lease");
  if (advertised !== undefined && !advertisedOk(advertised))
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_advertised_max_records");
  if (mirror !== undefined && mirror !== "on")
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_fence_mirror");
  if (timeoutBusy !== undefined && timeoutBusy !== "on")
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_claim_timeout_busy");
  if (bufferBusy !== undefined && bufferBusy !== "on")
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_buffer_lock_busy");
  if (bufferRetry !== undefined && bufferRetry !== "on")
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_buffer_lock_retry");
  if (lockWait !== undefined && !claimLockWaitOk(lockWait))
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_claim_lock_wait");
  if (retryBudget !== undefined && !lockRetryBudgetOk(retryBudget))
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_lock_retry_budget");
  if (originFence !== undefined && originFence !== "on")
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_origin_claim_fence");
  if (turnFenceRegister !== undefined && turnFenceRegister !== "on")
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_turn_fence_register");
  if (stoppedByMarker !== undefined && stoppedByMarker !== true)
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_stopped_by_marker");
  if (stoppedAll !== undefined && typeof stoppedAll !== "boolean")
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_stopped_all");
  if (orgs !== undefined && (!Array.isArray(orgs) || orgs.length === 0 || new Set(orgs).size !== orgs.length ||
      orgs.some((org) => typeof org !== "string" || !STOPPED_ORG.test(org))))
    privateIngestRefuse(live ? "private_ingest_live_cutover" : "private_ingest_profile_stopped_orgs");
  return {
    ...(mirror === "on" ? { s3FenceMirror: "on" as const } : {}),
    ...(orgs === undefined ? {} : { httpAdmissionStoppedOrgs: [...(orgs as string[])] }),
    ...(stoppedByMarker === true ? { httpAdmissionStoppedByMarker: true as const } : {}),
    ...(stoppedAll === undefined ? {} : { legacyAdmissionStoppedAll: stoppedAll as boolean }),
    ...(timeoutBusy === "on" ? { claimTimeoutBusy: "on" as const } : {}),
    ...(bufferBusy === "on" ? { bufferLockBusy: "on" as const } : {}),
    ...(bufferRetry === "on" ? { bufferLockRetry: "on" as const } : {}),
    ...(lockWait === undefined ? {} : { claimLockWaitMs: lockWait as number }),
    ...(retryBudget === undefined ? {} : { lockRetryBudgetMs: retryBudget as number }),
    ...(originFence === "on" ? { originClaimFence: "on" as const } : {}),
    ...(turnFenceRegister === "on" ? { turnFenceRegister: "on" as const } : {}),
    ...(advertised === undefined ? {} : { advertisedMaxRecords: advertised as number }),
    ...(inflight === undefined ? {} : { inflightLease: inflight }),
  };
}

/**
 * The cutover controls from the protected environment's variables. Unset or empty: the control is off.
 *   PRIVATE_INGEST_S3_FENCE_MIRROR             "on" or unset/empty; anything else refuses.
 *   PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS comma-separated org UUIDs or unset/empty; whitespace around an
 *                                              entry is not accepted, so a typo never silently drops an org.
 *   PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER  "true" or unset/empty.
 *   PRIVATE_INGEST_LEGACY_ADMISSION_STOPPED_ALL      "true", "false" or unset/empty.
 *   PRIVATE_INGEST_CLAIM_TIMEOUT_BUSY          "on" or unset/empty; anything else refuses.
 *   PRIVATE_INGEST_BUFFER_LOCK_BUSY            "on" or unset/empty; anything else refuses.
 *   PRIVATE_INGEST_BUFFER_LOCK_RETRY           "on" or unset/empty; anything else refuses.
 *   PRIVATE_INGEST_CLAIM_LOCK_WAIT_MS          decimal digits, 25..2000, or unset/empty; signs, spaces, exponents,
 *                                              hex and fractions refuse.
 *   PRIVATE_INGEST_LOCK_RETRY_BUDGET_MS        decimal digits, 5050..10000, or unset/empty (off); "0", signs, spaces,
 *                                              exponents, hex, leading zeros and fractions refuse.
 *   PRIVATE_INGEST_ORIGIN_CLAIM_FENCE          "on" or unset/empty; anything else refuses.
 *   PRIVATE_INGEST_TURN_FENCE_REGISTER         "on" or unset/empty; anything else refuses.
 *   PRIVATE_INGEST_ADVERTISED_MAX_RECORDS      decimal digits 1..500 (no sign, leading zero, space or fraction), or
 *                                              unset/empty; anything else refuses.
 *   PRIVATE_INGEST_INFLIGHT_LEASE              "observe", "on" or unset/empty; anything else (any other case or
 *                                              spacing included) refuses.
 */
export function privateIngestCutoverFromEnv(env: Record<string, string | undefined>): PrivateIngestCutover {
  const mirror = env.PRIVATE_INGEST_S3_FENCE_MIRROR ?? "", orgs = env.PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS ?? "";
  const stoppedByMarker = env.PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER ?? "";
  const stoppedAll = env.PRIVATE_INGEST_LEGACY_ADMISSION_STOPPED_ALL ?? "";
  if (stoppedAll !== "" && stoppedAll !== "true" && stoppedAll !== "false") privateIngestRefuse("private_ingest_profile_stopped_all");
  if (stoppedByMarker !== "" && stoppedByMarker !== "true") privateIngestRefuse("private_ingest_profile_stopped_by_marker");
  const timeoutBusy = env.PRIVATE_INGEST_CLAIM_TIMEOUT_BUSY ?? "", lockWait = env.PRIVATE_INGEST_CLAIM_LOCK_WAIT_MS ?? "";
  if (mirror !== "" && mirror !== "on") privateIngestRefuse("private_ingest_profile_fence_mirror");
  if (timeoutBusy !== "" && timeoutBusy !== "on") privateIngestRefuse("private_ingest_profile_claim_timeout_busy");
  const bufferBusy = env.PRIVATE_INGEST_BUFFER_LOCK_BUSY ?? "", bufferRetry = env.PRIVATE_INGEST_BUFFER_LOCK_RETRY ?? "";
  if (bufferBusy !== "" && bufferBusy !== "on") privateIngestRefuse("private_ingest_profile_buffer_lock_busy");
  if (bufferRetry !== "" && bufferRetry !== "on") privateIngestRefuse("private_ingest_profile_buffer_lock_retry");
  if (lockWait !== "" && !CLAIM_LOCK_WAIT_DIGITS.test(lockWait)) privateIngestRefuse("private_ingest_profile_claim_lock_wait");
  const retryBudget = env.PRIVATE_INGEST_LOCK_RETRY_BUDGET_MS ?? "";
  if (retryBudget !== "" && !LOCK_RETRY_BUDGET_DIGITS.test(retryBudget)) privateIngestRefuse("private_ingest_profile_lock_retry_budget");
  const originFence = env.PRIVATE_INGEST_ORIGIN_CLAIM_FENCE ?? "";
  const turnFenceRegister = env.PRIVATE_INGEST_TURN_FENCE_REGISTER ?? "";
  if (originFence !== "" && originFence !== "on") privateIngestRefuse("private_ingest_profile_origin_claim_fence");
  if (turnFenceRegister !== "" && turnFenceRegister !== "on") privateIngestRefuse("private_ingest_profile_turn_fence_register");
  const advertised = env.PRIVATE_INGEST_ADVERTISED_MAX_RECORDS ?? "";
  if (advertised !== "" && !ADVERTISED_DIGITS.test(advertised)) privateIngestRefuse("private_ingest_profile_advertised_max_records");
  const inflight = env.PRIVATE_INGEST_INFLIGHT_LEASE ?? "";
  if (inflight !== "" && !inflightLeaseOk(inflight)) privateIngestRefuse("private_ingest_profile_inflight_lease");
  return checkedCutover({
    ...(mirror === "on" ? { s3FenceMirror: "on" } : {}),
    ...(orgs === "" ? {} : { httpAdmissionStoppedOrgs: orgs.split(",") }),
    ...(stoppedByMarker === "true" ? { httpAdmissionStoppedByMarker: true } : {}),
    ...(stoppedAll === "" ? {} : { legacyAdmissionStoppedAll: stoppedAll === "true" }),
    ...(timeoutBusy === "on" ? { claimTimeoutBusy: "on" } : {}),
    ...(bufferBusy === "on" ? { bufferLockBusy: "on" } : {}),
    ...(bufferRetry === "on" ? { bufferLockRetry: "on" } : {}),
    ...(lockWait === "" ? {} : { claimLockWaitMs: Number(lockWait) }),
    ...(retryBudget === "" ? {} : { lockRetryBudgetMs: Number(retryBudget) }),
    ...(originFence === "on" ? { originClaimFence: "on" } : {}),
    ...(turnFenceRegister === "on" ? { turnFenceRegister: "on" } : {}),
    ...(advertised === "" ? {} : { advertisedMaxRecords: Number(advertised) }),
    ...(inflight === "" ? {} : { inflightLease: inflight }),
  });
}

/** The cutover controls a live version carries (its plain-text INGEST_* bindings), shape-checked. */
function liveCutover(version: CloudflareWorkerVersion): PrivateIngestCutover {
  const bindings = Array.isArray(version.resources?.bindings) ? version.resources.bindings : [];
  const text = (name: string) => {
    const rows = bindings.filter((binding) => binding.name === name);
    if (rows.length === 0) return undefined;
    if (rows.length !== 1 || rows[0]!.type !== "plain_text" || typeof rows[0]!.text !== "string")
      privateIngestRefuse("private_ingest_live_cutover");
    return rows[0]!.text as string;
  };
  const mirror = text("INGEST_S3_FENCE_MIRROR"), orgs = text("INGEST_HTTP_ADMISSION_STOPPED_ORGS");
  const stoppedByMarker = text("INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER");
  const stoppedAll = text("INGEST_LEGACY_ADMISSION_STOPPED_ALL");
  if (stoppedAll !== undefined && stoppedAll !== "true" && stoppedAll !== "false") privateIngestRefuse("private_ingest_live_cutover");
  if (stoppedByMarker !== undefined && stoppedByMarker !== "true") privateIngestRefuse("private_ingest_live_cutover");
  const timeoutBusy = text("INGEST_CLAIM_TIMEOUT_BUSY"), lockWait = text("INGEST_CLAIM_LOCK_WAIT_MS");
  const bufferBusy = text("INGEST_BUFFER_LOCK_BUSY"), bufferRetry = text("INGEST_BUFFER_LOCK_RETRY");
  const originFence = text("INGEST_ORIGIN_CLAIM_FENCE");
  const retryBudget = text("INGEST_LOCK_RETRY_BUDGET_MS");
  const turnFenceRegister = text("INGEST_TURN_FENCE_REGISTER");
  const advertised = text("INGEST_ADVERTISED_MAX_RECORDS");
  const inflight = text("INGEST_INFLIGHT_LEASE");
  if (lockWait !== undefined && !CLAIM_LOCK_WAIT_DIGITS.test(lockWait)) privateIngestRefuse("private_ingest_live_cutover");
  if (advertised !== undefined && !ADVERTISED_DIGITS.test(advertised)) privateIngestRefuse("private_ingest_live_cutover");
  if (retryBudget !== undefined && !LOCK_RETRY_BUDGET_DIGITS.test(retryBudget)) privateIngestRefuse("private_ingest_live_cutover");
  return checkedCutover({
    ...(mirror === undefined ? {} : { s3FenceMirror: mirror }),
    ...(orgs === undefined ? {} : { httpAdmissionStoppedOrgs: orgs.split(",") }),
    ...(stoppedByMarker === "true" ? { httpAdmissionStoppedByMarker: true } : {}),
    ...(stoppedAll === undefined ? {} : { legacyAdmissionStoppedAll: stoppedAll === "true" }),
    ...(timeoutBusy === undefined ? {} : { claimTimeoutBusy: timeoutBusy }),
    ...(bufferBusy === undefined ? {} : { bufferLockBusy: bufferBusy }),
    ...(bufferRetry === undefined ? {} : { bufferLockRetry: bufferRetry }),
    ...(lockWait === undefined ? {} : { claimLockWaitMs: Number(lockWait) }),
    ...(retryBudget === undefined ? {} : { lockRetryBudgetMs: Number(retryBudget) }),
    ...(originFence === undefined ? {} : { originClaimFence: originFence }),
    ...(turnFenceRegister === undefined ? {} : { turnFenceRegister }),
    ...(advertised === undefined ? {} : { advertisedMaxRecords: Number(advertised) }),
    ...(inflight === undefined ? {} : { inflightLease: inflight }),
  }, true);
}

function liveNeonExit(version: CloudflareWorkerVersion): "on" | undefined {
  const bindings = Array.isArray(version.resources?.bindings) ? version.resources.bindings : [];
  const rows = bindings.filter((binding) => binding.name === "SESSIONS_NEON_EXIT");
  if (rows.length === 0) return undefined;
  if (rows.length !== 1 || rows[0]!.type !== "plain_text" || rows[0]!.text !== "true")
    privateIngestRefuse("private_ingest_live_neon_exit");
  return "on";
}

const KMS_ARN = /^arn:aws:kms:us-east-1:[0-9]{12}:key\/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;

/** Exact tracked production profile. A newly added stack option is off until this contract reviews it. */
export function privateIngestReleasePhase(
  input: CloudflareStageInputs,
  contract: PrivateIngestGenerationContract = PRIVATE_INGEST_GENERATION_CONTRACT,
): PrivateIngestReleasePhase {
  const c = checkedContract(contract);
  const profile = input.sessionIngest as unknown as Record<string, unknown>;
  const overlap = overlapShape(profile);
  for (const [key, value] of Object.entries(COMMON_PROFILE))
    if (profile[key] !== (key === "expectedGeneration" ? c.generation : value))
      privateIngestRefuse("private_ingest_profile_common");
  if (!KMS_ARN.test(String(profile.kmsKeyArn ?? "")) ||
      (profile.custodySource !== undefined && profile.custodySource !== "shadow" && profile.custodySource !== "frozen-supabase"))
    privateIngestRefuse("private_ingest_profile_target");
  const allowed = new Set([
    ...Object.keys(COMMON_PROFILE),
    "kmsKeyArn",
    "custodySource",
    "asyncAdmission",
    "syncAdmissionFrozenReceipt",
    "overlapGeneration",
    "neonExit",
    ...PRIVATE_INGEST_CUTOVER_KEYS,
  ]);
  if (Object.keys(profile).some((key) => !allowed.has(key)))
    privateIngestRefuse("private_ingest_profile_extra");
  checkedCutover(profile);
  if (profile.neonExit !== undefined &&
      (profile.neonExit !== "on" || profile.acceptanceMode !== "buffered" ||
       profile.custodySource !== "frozen-supabase" || profile.replicaMode !== "off"))
    privateIngestRefuse("private_ingest_profile_neon_exit");
  if (overlap !== undefined) {
    if (c.overlap === null) privateIngestRefuse("private_ingest_profile_overlap_unreviewed");
    // The pair is only offered while the reviewed expected generation is still G.
    if (c.generation !== c.overlap.from) privateIngestRefuse("private_ingest_profile_overlap_stale");
    if (overlap !== c.overlap.to) privateIngestRefuse("private_ingest_profile_overlap_unexpected");
  }
  const base = basePhase(profile);
  return overlap === undefined ? base : `${base}-overlap`;
}

function basePhase(profile: Record<string, unknown>): PrivateIngestBasePhase {
  const asyncAdmission = profile.asyncAdmission,
    frozenReceipt = profile.syncAdmissionFrozenReceipt;
  if (profile.custodySource === undefined || profile.custodySource === "shadow") {
    if (asyncAdmission !== "drain" || frozenReceipt !== undefined)
      privateIngestRefuse("private_ingest_profile_phase");
    return profile.custodySource === "shadow" ? "step-0-shadow" : "baseline-drain";
  }
  if (asyncAdmission === "drain" && frozenReceipt === undefined)
    return "step-1-custody";
  if (asyncAdmission === "drain" && frozenReceipt === "on")
    return "step-2-frozen-receipt";
  if (asyncAdmission === "on" && frozenReceipt === "on")
    return "step-4-async-on";
  return privateIngestRefuse("private_ingest_profile_phase");
}

export type CloudflareVersionBinding = {
  name?: unknown;
  type?: unknown;
  text?: unknown;
  id?: unknown;
  queue_name?: unknown;
  store_id?: unknown;
  secret_name?: unknown;
};

export type CloudflareActiveDeployment = {
  id?: unknown;
  created_on?: unknown;
  versions?: Array<{ version_id?: unknown; percentage?: unknown }>;
};

export type CloudflareWorkerVersion = {
  id?: unknown;
  number?: unknown;
  created_on?: unknown;
  resources?: {
    bindings?: CloudflareVersionBinding[];
    script_runtime?: {
      compatibility_date?: unknown;
      compatibility_flags?: unknown;
    };
  };
};

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u;

/** Select the current deployment's sole 100% version. Split or missing current state is never guessed through. */
export function privateIngestActiveVersion(value: unknown): { deploymentId: string; versionId: string; createdOn: string | null } {
  const deployments = (value as { deployments?: CloudflareActiveDeployment[] })?.deployments;
  // Cloudflare may retain older deployment records after the current one. The API orders the
  // current deployment first (the same contract used by the Reader preservation gate).
  if (!Array.isArray(deployments) || deployments.length === 0)
    privateIngestRefuse("private_ingest_live_deployment_count");
  const deployment = deployments[0]!, versions = deployment.versions;
  if (!UUID.test(String(deployment.id ?? "")) || !Array.isArray(versions) || versions.length !== 1 ||
      versions[0]?.percentage !== 100 || !UUID.test(String(versions[0]?.version_id ?? "")))
    privateIngestRefuse("private_ingest_live_deployment_split");
  return {
    deploymentId: String(deployment.id),
    versionId: String(versions[0]!.version_id),
    createdOn: typeof deployment.created_on === "string" ? deployment.created_on : null,
  };
}

function named(bindings: CloudflareVersionBinding[], name: string): CloudflareVersionBinding {
  const rows = bindings.filter((binding) => binding.name === name);
  if (rows.length !== 1) privateIngestRefuse("private_ingest_live_binding_inventory");
  return rows[0]!;
}

function expectTarget(binding: CloudflareVersionBinding, values: Record<string, unknown>): void {
  for (const [key, value] of Object.entries(values))
    if (binding[key as keyof CloudflareVersionBinding] !== value)
      privateIngestRefuse("private_ingest_live_binding_target");
}

export interface PrivateIngestReadback {
  status: "PRIVATE_INGEST_LIVE_READBACK_PASS";
  phase: PrivateIngestReleasePhase;
  deploymentId: string;
  versionId: string;
  createdOn: string | null;
  bindingCount: number;
  profileSha256: string;
}

export interface PrivateIngestTransitionReadback {
  status: "PRIVATE_INGEST_LIVE_TRANSITION_PASS";
  from: PrivateIngestReleasePhase;
  to: PrivateIngestReleasePhase;
  deploymentId: string;
  versionId: string;
  /** Present only while a reviewed overlap pair exists: the live and target generation sets. */
  generationFrom?: PrivateIngestGenerationState;
  generationTo?: PrivateIngestGenerationState;
}

/** G = single reviewed `from`, G+H = overlap, H = single reviewed `to`. */
export type PrivateIngestGenerationState = "G" | "G+H" | "H";

/**
 * Verify the deployed version against the tracked profile. The provider may include module bindings;
 * those are allowed, but every INGEST_* variable and every runtime binding is exact and unique.
 */
function privateIngestVersionEvidence(
  input: CloudflareStageInputs,
  active: ReturnType<typeof privateIngestActiveVersion>,
  version: CloudflareWorkerVersion,
): Pick<PrivateIngestReadback, "bindingCount" | "profileSha256"> {
  if (version.id !== active.versionId || !Array.isArray(version.resources?.bindings))
    privateIngestRefuse("private_ingest_live_version_identity");
  const bindings = version.resources.bindings;
  const names = bindings.map((binding) => binding.name).filter((name): name is string => typeof name === "string");
  if (new Set(names).size !== names.length)
    privateIngestRefuse("private_ingest_live_binding_duplicate");
  const vars = sessionIngestVars(input.sessionIngest);
  // Causal revert detection: a live accept set the profile does not declare means the overlap was
  // removed from source while the Worker still accepts {G, H}. That is never read back as a pass.
  if (vars.INGEST_ACCEPT_GENERATIONS === undefined && names.includes("INGEST_ACCEPT_GENERATIONS"))
    privateIngestRefuse("private_ingest_live_undeclared_overlap");
  for (const [name, text] of Object.entries(vars))
    expectTarget(named(bindings, name), { type: "plain_text", text });
  const expectedIngest = new Set([
    ...Object.keys(vars),
    "INGEST_FANOUT",
    "INGEST_ADMISSION",
    "INGEST_SIGNING_KEY",
  ]);
  if (names.some((name) => name.startsWith("INGEST_") && !expectedIngest.has(name)))
    privateIngestRefuse("private_ingest_live_unknown_flag");
  if (input.sessionIngest.neonExit !== "on" && names.includes("SESSIONS_NEON_EXIT"))
    privateIngestRefuse("private_ingest_live_neon_exit");
  expectTarget(named(bindings, "HYPERDRIVE"), { type: "hyperdrive", id: input.sessionIngest.hyperdriveId });
  expectTarget(named(bindings, "INGEST_FANOUT"), { type: "queue", queue_name: FANOUT_QUEUE });
  if (resolvedAsyncAdmission(input.sessionIngest) !== "off")
    expectTarget(named(bindings, "INGEST_ADMISSION"), { type: "queue", queue_name: ADMISSION_QUEUE });
  for (const [name, secretName] of [
    ["S3_ACCESS_KEY_ID", S3_ACCESS_KEY_SECRET],
    ["S3_SECRET_ACCESS_KEY", S3_SECRET_KEY_SECRET],
    ["INGEST_SIGNING_KEY", SIGNING_KEY_SECRET],
  ] as const)
    expectTarget(named(bindings, name), {
      type: "secrets_store_secret",
      store_id: input.sessionIngest.secretsStoreId,
      secret_name: secretName,
    });
  const runtime = version.resources.script_runtime;
  if (runtime?.compatibility_date !== COMPATIBILITY_DATE)
    privateIngestRefuse("private_ingest_live_compatibility_date");
  const flags = runtime?.compatibility_flags;
  if (!Array.isArray(flags) || COMPATIBILITY_FLAGS.some((flag) => !flags.includes(flag)))
    privateIngestRefuse("private_ingest_live_compatibility_flags");
  const profileSha256 = createHash("sha256").update(JSON.stringify(input.sessionIngest)).digest("hex");
  return { bindingCount: bindings.length, profileSha256 };
}

export function privateIngestVersionReadback(
  input: CloudflareStageInputs,
  active: ReturnType<typeof privateIngestActiveVersion>,
  version: CloudflareWorkerVersion,
): PrivateIngestReadback {
  const phase = privateIngestReleasePhase(input);
  return {
    status: "PRIVATE_INGEST_LIVE_READBACK_PASS",
    phase,
    deploymentId: active.deploymentId,
    versionId: active.versionId,
    createdOn: active.createdOn,
    ...privateIngestVersionEvidence(input, active, version),
  };
}

function profileFor(
  base: PrivateIngestBasePhase,
  kmsKeyArn: string,
  expectedGeneration: string,
  overlapGeneration?: string,
): CloudflareStageInputs {
  const sessionIngest: SessionIngestInputs = {
    ...COMMON_PROFILE,
    expectedGeneration,
    kmsKeyArn,
    ...(base === "baseline-drain" ? {} : { custodySource: base === "step-0-shadow" ? "shadow" as const : "frozen-supabase" as const }),
    asyncAdmission: base === "step-4-async-on" ? "on" : "drain",
    ...(base === "step-2-frozen-receipt" || base === "step-4-async-on"
      ? { syncAdmissionFrozenReceipt: "on" as const }
      : {}),
    ...(overlapGeneration === undefined ? {} : { overlapGeneration }),
  };
  return { sessionIngest };
}

const BASE_PHASES = [
  "baseline-drain",
  "step-0-shadow",
  "step-1-custody",
  "step-2-frozen-receipt",
  "step-4-async-on",
] as const;

function splitPhase(phase: PrivateIngestReleasePhase): { base: PrivateIngestBasePhase; overlap: boolean } {
  const overlap = phase.endsWith("-overlap");
  const base = (overlap ? phase.slice(0, -"-overlap".length) : phase) as PrivateIngestBasePhase;
  if (!(BASE_PHASES as readonly string[]).includes(base)) privateIngestRefuse("private_ingest_profile_phase");
  return { base, overlap };
}

export function privateIngestProfileForPhase(
  phase: PrivateIngestReleasePhase,
  kmsKeyArn: string,
  contract: PrivateIngestGenerationContract = PRIVATE_INGEST_GENERATION_CONTRACT,
): CloudflareStageInputs {
  const c = checkedContract(contract), { base, overlap } = splitPhase(phase);
  if (!overlap) return profileFor(base, kmsKeyArn, c.generation);
  if (c.overlap === null) privateIngestRefuse("private_ingest_profile_overlap_unreviewed");
  if (c.generation !== c.overlap.from) privateIngestRefuse("private_ingest_profile_overlap_stale");
  return profileFor(base, kmsKeyArn, c.overlap.from, c.overlap.to);
}

/**
 * A forward step must be observed independently on the live 100% version; rollbacks unwind one step,
 * including custody shadow (baseline-drain <-> step-0-shadow <-> step-1-custody, no direct skip).
 * The generation axis moves only with the rollout phase held fixed: G -> G+H -> H, or G+H -> G.
 */
export function privateIngestTransitionReadback(
  input: CloudflareStageInputs,
  active: ReturnType<typeof privateIngestActiveVersion>,
  version: CloudflareWorkerVersion,
  contract: PrivateIngestGenerationContract = PRIVATE_INGEST_GENERATION_CONTRACT,
): PrivateIngestTransitionReadback {
  const c = checkedContract(contract);
  const to = privateIngestReleasePhase(input, c), kmsKeyArn = input.sessionIngest.kmsKeyArn;
  const target = splitPhase(to);
  // A dormant contract never admits a live accept set: reverting the reviewed pair while the Worker
  // still accepts {G, H} is refused here with its own code instead of an ambiguous phase miss.
  if (c.overlap === null && Array.isArray(version.resources?.bindings) &&
      version.resources.bindings.some((binding) => binding.name === "INGEST_ACCEPT_GENERATIONS"))
    privateIngestRefuse("private_ingest_live_undeclared_overlap");
  const label = (generation: string): PrivateIngestGenerationState =>
    c.overlap === null || generation === c.overlap.from ? "G" : "H";
  // Live orthogonal controls join every candidate, so the rollout phase is read independently of them.
  const cutover = liveCutover(version), currentNeonExit = liveNeonExit(version);
  const withLiveAxes = (profile: CloudflareStageInputs): CloudflareStageInputs =>
    ({ ...profile, sessionIngest: { ...profile.sessionIngest, ...cutover,
      ...(currentNeonExit === "on" ? { neonExit: "on" as const } : {}) } });
  const candidates: Array<[PrivateIngestBasePhase, PrivateIngestGenerationState, boolean, CloudflareStageInputs]> = [];
  for (const base of BASE_PHASES) {
    candidates.push([base, label(c.generation), false, withLiveAxes(profileFor(base, kmsKeyArn, c.generation))]);
    if (c.overlap !== null) {
      const other = c.generation === c.overlap.from ? c.overlap.to : c.overlap.from;
      candidates.push([base, label(other), false, withLiveAxes(profileFor(base, kmsKeyArn, other))]);
      candidates.push([base, "G+H", true, withLiveAxes(profileFor(base, kmsKeyArn, c.overlap.from, c.overlap.to))]);
    }
  }
  const matches = candidates.filter(([, , , candidate]) => {
    try { privateIngestVersionEvidence(candidate, active, version); return true; }
    catch { return false; }
  });
  if (matches.length !== 1) privateIngestRefuse("private_ingest_live_phase");
  const [fromBase, generationFrom, fromOverlap] = matches[0]!;
  const generationTo: PrivateIngestGenerationState = target.overlap ? "G+H" : label(c.generation);
  const from: PrivateIngestReleasePhase = fromOverlap ? `${fromBase}-overlap` : fromBase;
  // Toggle the release profile in its own observed deploy; never combine it with a phase move.
  if (currentNeonExit !== input.sessionIngest.neonExit && fromBase !== target.base)
    privateIngestRefuse("private_ingest_live_transition");
  // step-0-shadow is mandatory between baseline-drain and step-1-custody in both directions.
  const allowed: Record<PrivateIngestBasePhase, readonly PrivateIngestBasePhase[]> = {
    "baseline-drain": ["baseline-drain", "step-0-shadow"],
    "step-0-shadow": ["baseline-drain", "step-0-shadow", "step-1-custody"],
    "step-1-custody": ["step-0-shadow", "step-1-custody", "step-2-frozen-receipt"],
    "step-2-frozen-receipt": ["step-1-custody", "step-2-frozen-receipt", "step-4-async-on"],
    "step-4-async-on": ["step-2-frozen-receipt", "step-4-async-on"],
  };
  const generationMoves: ReadonlyArray<readonly [PrivateIngestGenerationState, PrivateIngestGenerationState]> = [
    ["G", "G+H"], // open: add H while still bound to G
    ["G+H", "H"], // finish: after PASS at H and the rebind
    ["G+H", "G"], // rollback: drop H, still bound to G
  ];
  // While {G, H} is live the rollout phase is frozen: only a same-phase redeploy is a no-move.
  if (generationFrom === generationTo
    ? !allowed[target.base].includes(fromBase) || (generationTo === "G+H" && fromBase !== target.base)
    : fromBase !== target.base ||
      !generationMoves.some(([a, b]) => a === generationFrom && b === generationTo))
    privateIngestRefuse("private_ingest_live_transition");
  return {
    status: "PRIVATE_INGEST_LIVE_TRANSITION_PASS",
    from,
    to,
    deploymentId: active.deploymentId,
    versionId: active.versionId,
    ...(c.overlap === null ? {} : { generationFrom, generationTo }),
  };
}
