import { exactTrueFlag, parseDirectoryWorkspaces } from "../session-read-api/config.ts";

export const WORK_GROUPS_PRODUCER_ENABLED = "WORK_GROUPS_PRODUCER_ENABLED";
export const WORK_GROUPS_PRODUCER_INTERVAL_SECONDS = "WORK_GROUPS_PRODUCER_INTERVAL_SECONDS";
export const READ_API_DIRECTORY_WORKSPACES = "READ_API_DIRECTORY_WORKSPACES";
export const WORK_GROUPS_PRODUCER_DEFAULT_INTERVAL_SECONDS = 120;
/** Exactly "true": publish through sessions.work_groups_publish_v2 (20261208013000) so labels attach. Default v1. */
export const WORK_GROUPS_PRODUCER_PUBLISH_V2 = "WORK_GROUPS_PRODUCER_PUBLISH_V2";

export interface WorkGroupsProducerConfig {
  intervalMs: number;
  workspaces: ReadonlySet<string> | "*";
  publishV2: boolean;
}

export const workGroupsProducerEnabled = (env: Record<string, unknown>): boolean =>
  exactTrueFlag(env[WORK_GROUPS_PRODUCER_ENABLED]);

export function workGroupsProducerConfig(env: Record<string, unknown>): WorkGroupsProducerConfig {
  const raw = env[WORK_GROUPS_PRODUCER_INTERVAL_SECONDS];
  const seconds = raw === undefined || raw === ""
    ? WORK_GROUPS_PRODUCER_DEFAULT_INTERVAL_SECONDS
    : typeof raw === "string" && /^[0-9]+$/u.test(raw.trim()) ? Number(raw.trim()) : Number.NaN;
  if (!Number.isSafeInteger(seconds) || seconds < 1)
    throw new Error(`work groups producer: ${WORK_GROUPS_PRODUCER_INTERVAL_SECONDS} must be an integer >= 1`);
  const allowed = env[READ_API_DIRECTORY_WORKSPACES];
  return {
    intervalMs: seconds * 1_000,
    workspaces: parseDirectoryWorkspaces(typeof allowed === "string" ? allowed : undefined),
    publishV2: exactTrueFlag(env[WORK_GROUPS_PRODUCER_PUBLISH_V2]),
  };
}
