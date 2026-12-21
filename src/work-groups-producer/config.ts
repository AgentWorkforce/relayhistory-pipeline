import { exactTrueFlag, parseDirectoryWorkspaces } from "../session-read-api/config.ts";

export const WORK_GROUPS_PRODUCER_ENABLED = "WORK_GROUPS_PRODUCER_ENABLED";
export const WORK_GROUPS_PRODUCER_RUN_ONCE = "WORK_GROUPS_PRODUCER_RUN_ONCE";
export const WORK_GROUPS_PRODUCER_INTERVAL_SECONDS = "WORK_GROUPS_PRODUCER_INTERVAL_SECONDS";
export const READ_API_DIRECTORY_WORKSPACES = "READ_API_DIRECTORY_WORKSPACES";
export const WORK_GROUPS_REF_TIERS_ENABLED = "WORK_GROUPS_REF_TIERS_ENABLED";
export const WORK_GROUPS_PRODUCER_DEFAULT_INTERVAL_SECONDS = 120;

export interface WorkGroupsProducerConfig {
  intervalMs: number;
  runOnce: boolean;
  workspaces: ReadonlySet<string> | "*";
  /** WORK_GROUPS_REF_TIERS_ENABLED exactly "true": also publish the task-ID and pull-request suggestions. Absent: off. */
  refTiers?: true;
}

export const workGroupsProducerEnabled = (env: Record<string, unknown>): boolean =>
  exactTrueFlag(env[WORK_GROUPS_PRODUCER_ENABLED]);

/** A typo must never turn a bounded Job into the continuous producer. */
export function workGroupsProducerRunOnce(env: Record<string, unknown>): boolean {
  const raw = env[WORK_GROUPS_PRODUCER_RUN_ONCE];
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw === "true") return true;
  throw new Error(`work groups producer: ${WORK_GROUPS_PRODUCER_RUN_ONCE} must be unset, "", "true" or "false"`);
}

export function workGroupsProducerConfig(env: Record<string, unknown>): WorkGroupsProducerConfig {
  const raw = env[WORK_GROUPS_PRODUCER_INTERVAL_SECONDS];
  const seconds = raw === undefined || raw === ""
    ? WORK_GROUPS_PRODUCER_DEFAULT_INTERVAL_SECONDS
    : typeof raw === "string" && /^[0-9]+$/u.test(raw.trim()) ? Number(raw.trim()) : Number.NaN;
  if (!Number.isSafeInteger(seconds) || seconds < 1)
    throw new Error(`work groups producer: ${WORK_GROUPS_PRODUCER_INTERVAL_SECONDS} must be an integer >= 1`);
  const allowed = env[READ_API_DIRECTORY_WORKSPACES];
  const workspaces = parseDirectoryWorkspaces(typeof allowed === "string" ? allowed : undefined);
  const runOnce = workGroupsProducerRunOnce(env);
  if (runOnce && (workspaces === "*" || workspaces.size !== 1))
    throw new Error(`work groups producer: ${WORK_GROUPS_PRODUCER_RUN_ONCE} requires exactly one ${READ_API_DIRECTORY_WORKSPACES} entry`);
  return {
    intervalMs: seconds * 1_000,
    runOnce,
    workspaces,
    ...(exactTrueFlag(env[WORK_GROUPS_REF_TIERS_ENABLED]) ? { refTiers: true as const } : {}),
  };
}
