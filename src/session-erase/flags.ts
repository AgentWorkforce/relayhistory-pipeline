export const ERASE_FENCE_FLAG = "SESSION_ERASE_FENCE_ENFORCED";
export const ERASE_BYTES_FLAG = "SESSION_ERASE_BYTES_ENABLED";
export function eraseRuntimeFlag(env: Record<string, string | undefined>, name: string): boolean {
  const raw = env[name];
  if (raw === undefined || raw === "" || raw === "0") return false;
  if (raw === "1") return true;
  throw new Error(`96bulls: ${name} must be unset, "0" or "1"`);
}
export function eraseRuntimeSettings(env: Record<string, string | undefined>, api: { enabled: boolean }, admission?: unknown) {
  const enforced = eraseRuntimeFlag(env, ERASE_FENCE_FLAG), bytes = eraseRuntimeFlag(env, ERASE_BYTES_FLAG);
  if ((api.enabled || bytes) && !enforced) throw Error(`96bulls: operator erase needs ${ERASE_FENCE_FLAG}=1`);
  if (enforced && admission) throw Error("96bulls: operator erase requires synchronous self-host admission");
  if (enforced && env.HISTORY_UPLOAD_DIRECT && env.HISTORY_UPLOAD_DIRECT !== "off")
    throw Error("96bulls: operator erase requires direct desktop uploads to remain off");
  return { ...(enforced ? { eraseFenceEnforced: true as const } : {}), ...(bytes ? { eraseBytesEnabled: true as const } : {}) };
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
