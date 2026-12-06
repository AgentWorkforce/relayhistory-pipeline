import type { SqlQuery } from "../session-read-api/liveness.ts";
import type { AdvisorWorkspace } from "../shared/advisor-dirty-marker.ts";
import { errorFields, log } from "../shared/log.ts";

const WORKSPACES_PER_TICK = 10;
const CLAIM_SQL = "SELECT org_id, workspace_id, version, lease_id FROM sessions.coordination_advisor_dirty_claim_v1($1, $2)";
const FINISH_SQL = "SELECT sessions.coordination_advisor_dirty_finish_v1($1, $2, $3, $4, $5)";
const BACKSTOP_SQL = "SELECT org_id, workspace_id FROM sessions.coordination_advisor_dirty_backstop_v1($1, $2, $3, $4)";

interface TenantRow { org_id: string; workspace_id: string }
interface Lease extends TenantRow { version: string; lease_id: string }

/** A slow keyset sweep feeds the same leases as the fact writers, one bounded page per tick. */
export function dirtyWorkspaceScanner(backstopEveryMs: number) {
  let nextBackstop = Number.NEGATIVE_INFINITY;
  let cursor: TenantRow | undefined;
  return async (db: SqlQuery, now: Date, allowed: string[] | null, scan: (workspace: AdvisorWorkspace) => Promise<boolean>) => {
    if (allowed?.length !== 0 && now.getTime() >= nextBackstop) {
      try {
        const { rows } = await db.query<TenantRow>(BACKSTOP_SQL,
          [allowed, cursor?.org_id ?? null, cursor?.workspace_id ?? null, WORKSPACES_PER_TICK]);
        cursor = rows.length === WORKSPACES_PER_TICK ? rows.at(-1) : undefined;
        if (!cursor) nextBackstop = now.getTime() + backstopEveryMs;
      } catch (err) {
        log.warn("coordination advisor dirty backstop failed", { count: 1, ...errorFields(err) });
      }
    }

    // An empty allowlist can still retire expired queue entries without running any scans.
    const { rows } = await db.query<Lease>(CLAIM_SQL, [allowed, WORKSPACES_PER_TICK]);
    for (const row of rows) {
      const { org_id, workspace_id, version, lease_id } = row;
      const succeeded = await scan({ orgId: org_id, workspaceId: workspace_id });
      try {
        await db.query(FINISH_SQL, [org_id, workspace_id, version, lease_id, succeeded]);
      } catch (err) {
        log.warn("coordination advisor dirty lease settlement failed", { org_id, workspace_id, count: 1, ...errorFields(err) });
      }
    }
  };
}
