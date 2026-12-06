import pg, { type PoolConfig } from "pg";
import { log } from "./log.ts";
import { postgresConnectionString } from "./postgres-tls.ts";

export const COORDINATION_ADVISOR_TRIGGERS_ENABLED = "COORDINATION_ADVISOR_TRIGGERS_ENABLED";
export const advisorTriggersEnabled = (env: Record<string, unknown>) => env[COORDINATION_ADVISOR_TRIGGERS_ENABLED] === "true";

export interface AdvisorWorkspace {
  orgId: string;
  workspaceId: string;
}

export type AdvisorDirtyMarker = (workspace: AdvisorWorkspace) => void;
export const MARK_ADVISOR_DIRTY_SQL = "SELECT sessions.coordination_advisor_dirty_mark_v1($1, $2)";
const MAX_PENDING = 128;

/** One detached write at a time. A later publication during a write gets its own mark. */
export function advisorDirtyMarker(write: (workspace: AdvisorWorkspace) => Promise<unknown>): AdvisorDirtyMarker {
  const pending = new Map<string, AdvisorWorkspace>();
  let running = false;
  const drain = async () => {
    running = true;
    try {
      for (const [key, workspace] of pending) {
        pending.delete(key);
        try {
          await write(workspace);
        } catch {
          log.warn("coordination advisor dirty mark failed", { count: 1 });
        }
      }
    } finally {
      running = false;
    }
  };
  return (workspace) => {
    const key = JSON.stringify([workspace.orgId, workspace.workspaceId]);
    if (pending.has(key)) return;
    if (pending.size >= MAX_PENDING) {
      log.warn("coordination advisor dirty mark buffer full", { count: 1 });
      return;
    }
    pending.set(key, { orgId: workspace.orgId, workspaceId: workspace.workspaceId });
    if (!running) void drain();
  };
}

/** The marker has its own lazy connection and bounded waits so it cannot occupy a facts-writer pool slot. */
export function postgresAdvisorDirtyMarker(url: string, ssl: PoolConfig["ssl"]): AdvisorDirtyMarker {
  const pool = new pg.Pool({
    connectionString: postgresConnectionString(url), ssl, max: 1, allowExitOnIdle: true,
    connectionTimeoutMillis: 1_000, query_timeout: 2_000, statement_timeout: 1_000,
  });
  pool.on("error", () => log.warn("coordination advisor dirty mark connection failed", { count: 1 }));
  return advisorDirtyMarker(({ orgId, workspaceId }) => pool.query(MARK_ADVISOR_DIRTY_SQL, [orgId, workspaceId]));
}
