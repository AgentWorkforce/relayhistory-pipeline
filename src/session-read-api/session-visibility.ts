/**
 * Batched caller-scoped session visibility for relay_tasks. The SECURITY
 * DEFINER reader owns the visibility predicate; this adapter only probes the
 * installed boundary and validates its rows.
 */
import type { SqlQuery, TenantRunner } from "./liveness.ts";

export const SESSION_VISIBILITY_MAX_REFS = 3_000;
export const SESSION_VISIBILITY_BODY_MAX_BYTES = 2 * 1024 * 1024;
export const SESSION_VISIBILITY_PATH = "/v1/sessions/visibility";
export const SESSION_VISIBILITY_READER_SIGNATURE = "sessions.session_visibility_v1(text,text,text,jsonb)";

export interface SessionVisibilityRef {
  source: string;
  sessionId: string;
}

export interface SessionVisibilitySource {
  /** Null means the SECURITY DEFINER reader is not installed. */
  visible(args: {
    orgId: string;
    workspaceId: string;
    viewer: string;
    sessions: readonly SessionVisibilityRef[];
  }): Promise<SessionVisibilityRef[] | null>;
}

const INSTALLED_SQL = "SELECT to_regprocedure($1) IS NOT NULL AS installed";
export const SESSION_VISIBILITY_SQL = `SELECT source,session_id
  FROM sessions.session_visibility_v1($1,$2,$3,$4::jsonb)`;

/** Read-only SQL adapter. Authorization is applied inside the tenant transaction. */
export function sqlSessionVisibility(read: TenantRunner): SessionVisibilitySource {
  return {
    visible: (args) => read(args.orgId, args.workspaceId, async (q: SqlQuery) => {
      const installed = await q.query<{ installed: boolean }>(INSTALLED_SQL, [SESSION_VISIBILITY_READER_SIGNATURE]);
      if (!installed.rows[0]?.installed) return null;
      const { rows } = await q.query<Record<string, unknown>>(SESSION_VISIBILITY_SQL, [
        args.orgId,
        args.workspaceId,
        args.viewer,
        JSON.stringify(args.sessions.map(({ source, sessionId }) => ({ source, sessionId }))),
      ]);
      return rows.map((row) => {
        if (typeof row.source !== "string" || typeof row.session_id !== "string")
          throw new Error("session_visibility_reader_invalid");
        return { source: row.source, sessionId: row.session_id };
      });
    }),
  };
}
