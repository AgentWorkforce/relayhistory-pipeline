export const ERASE_FENCE_FLAG = "SESSION_ERASE_FENCE_ENFORCED";
export const ERASE_BYTES_FLAG = "SESSION_ERASE_BYTES_ENABLED";
export function eraseRuntimeFlag(env: Record<string, string | undefined>, name: string): boolean {
  const raw = env[name];
  if (raw === undefined || raw === "" || raw === "0") return false;
  if (raw === "1") return true;
  throw new Error(`96bulls: ${name} must be unset, "0" or "1"`);
}
/**
 * SESSION_ERASE_STAGES: how the erase worker treats staged payloads. "global" (unset, "" or "global", the default)
 * keeps the original proof that no staged payload exists anywhere, which holds only with synchronous admission, no
 * direct upload and the SQL ledger, so those stay refused. "scoped" proves only the org-scoped staged prefixes and
 * requires the inbox lifecycle rule that expires processed inbox copies (inbox-lifecycle.ts). It lifts the
 * async-admission and direct-upload refusals; selfhost-config.ts allows it only with INGEST_LEDGER=s3,
 * INGEST_S3_ERASE_FENCE=on and an S3 store. Anything else refuses startup.
 */
export const ERASE_STAGES_FLAG = "SESSION_ERASE_STAGES";
export function eraseStagesMode(raw: string | undefined): "global" | "scoped" {
  if (raw === undefined || raw === "" || raw === "global") return "global";
  if (raw === "scoped") return "scoped";
  throw new Error(`96bulls: ${ERASE_STAGES_FLAG} must be global or scoped`);
}
export function eraseRuntimeSettings(env: Record<string, string | undefined>, api: { enabled: boolean }, admission?: unknown) {
  const enforced = eraseRuntimeFlag(env, ERASE_FENCE_FLAG), bytes = eraseRuntimeFlag(env, ERASE_BYTES_FLAG);
  const scoped = eraseStagesMode(env[ERASE_STAGES_FLAG]) === "scoped";
  if ((api.enabled || bytes) && !enforced) throw Error(`96bulls: operator erase needs ${ERASE_FENCE_FLAG}=1`);
  if (scoped && !enforced) throw Error(`96bulls: ${ERASE_STAGES_FLAG}=scoped needs ${ERASE_FENCE_FLAG}=1`);
  // Staged copies processed after a pass are removed only by the re-verify sweeps of a worker-transition install.
  // Scoped lifts the async and direct-upload refusals only for an install that runs the erase worker.
  if (scoped && !bytes) throw Error(`96bulls: ${ERASE_STAGES_FLAG}=scoped needs ${ERASE_BYTES_FLAG}=1`);
  if (scoped && !eraseRuntimeFlag(env, "SESSION_ERASE_WORKER_TRANSITION"))
    throw Error(`96bulls: ${ERASE_STAGES_FLAG}=scoped with ${ERASE_BYTES_FLAG}=1 needs SESSION_ERASE_WORKER_TRANSITION=1`);
  if (enforced && admission && !scoped) throw Error("96bulls: operator erase requires synchronous self-host admission");
  if (enforced && !scoped && env.HISTORY_UPLOAD_DIRECT && env.HISTORY_UPLOAD_DIRECT !== "off")
    throw Error("96bulls: operator erase requires direct desktop uploads to remain off");
  return { ...(enforced ? { eraseFenceEnforced: true as const } : {}), ...(bytes ? { eraseBytesEnabled: true as const } : {}),
    ...(scoped ? { eraseStagesScoped: true as const } : {}) };
}

/**
 * SESSION_ERASE_UNVERIFIED_OUTCOME (design rev 7, migration 20261208030000): "1" lets a worker-transition
 * install emit the final `erased_unverified` receipt. Default off: Control and the dashboard do not render
 * that state yet. Off on a worker-transition install, erase admission refuses
 * (sessions.operator_erase_admission_v1(false) raises RH013) and the record RPC refuses, so the new state
 * is never emitted. Parsed like the other erase flags: unset, "" or "0" off; "1" on; anything else throws.
 */
export const ERASE_UNVERIFIED_OUTCOME_FLAG = "SESSION_ERASE_UNVERIFIED_OUTCOME";
export function eraseUnverifiedOutcomeEnabled(env: Record<string, string | undefined>): boolean {
  return eraseRuntimeFlag(env, ERASE_UNVERIFIED_OUTCOME_FLAG);
}

/**
 * SESSION_ERASE_WORKER_TRANSITION: the chart's durable expectation that this install selected the pilot worker
 * transition (design rev 7). It lives in the deployment values, outside the DB, so a restored or not-yet-cut-over
 * DB (expected, mode preexisting) and rolled-back values (not expected, mode worker_transition) both refuse erase
 * admission before any fence or completion. Parsed like the other erase flags.
 */
export const ERASE_WORKER_TRANSITION_FLAG = "SESSION_ERASE_WORKER_TRANSITION";
export function eraseWorkerTransitionExpected(env: Record<string, string | undefined>): boolean {
  return eraseRuntimeFlag(env, ERASE_WORKER_TRANSITION_FLAG);
}
