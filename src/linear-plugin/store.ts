import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { LinearIssue, Tenant } from "./contract.ts";

export type Transaction = <T>(run: (tx: SqlExecutor) => Promise<T>) => Promise<T>;
export interface Completion {
  source: string;
  session_id: string;
  job_id: string;
  completed_at: Date;
  explicit_keys: string[];
  pull_requests: string[];
}
export interface Context {
  owner_id: string;
  group_id: string | null;
  branch: string | null;
  title: string;
}
export interface Comment {
  group_id: string;
  issue_id: string;
  comment_id: string;
  revision: number;
  erasure: boolean;
  sessions: number;
  last_completed_on: string | null;
}
interface LeasedComment extends Comment {
  optedOutUsers: string[];
}

export function linearStore(scope: Tenant, transaction: Transaction) {
  const tenant = [scope.orgId, scope.workspaceId];
  const session = (item: Completion) => [...tenant, item.source, item.session_id];
  const comment = (item: Comment) => [...tenant, item.group_id, item.issue_id];
  const scoped: Transaction = (run) => transaction(async (tx) => {
    await tx.query("SELECT set_config('bulls96_plugin.org_id', $1, true), set_config('bulls96_plugin.workspace_id', $2, true)", tenant);
    return run(tx);
  });
  const lockState = (tx: SqlExecutor) => tx.query("SELECT sessions.linear_plugin_lock_v1($1, $2)", tenant);

  return {
    async takeCompletion(): Promise<Completion | undefined> {
      return scoped(async (tx) => (await tx.query<Completion>(`
        WITH due AS (
          SELECT org_id, workspace_id, source, session_id FROM sessions.linear_plugin_outbox
           WHERE org_id = $1 AND workspace_id = $2 AND next_attempt_at <= now()
           ORDER BY next_attempt_at, source, session_id LIMIT 1 FOR UPDATE SKIP LOCKED
        )
        UPDATE sessions.linear_plugin_outbox AS q SET next_attempt_at = now() + interval '1 minute'
          FROM due AS d WHERE (q.org_id, q.workspace_id, q.source, q.session_id) = (d.org_id, d.workspace_id, d.source, d.session_id)
        RETURNING q.source, q.session_id, q.job_id, q.completed_at, q.explicit_keys, q.pull_requests`, tenant)).rows[0]);
    },
    async context(item: Completion): Promise<Context | undefined> {
      return scoped(async (tx) => (await tx.query<Context>(
        "SELECT * FROM sessions.linear_plugin_context_v1($1, $2, $3, $4)", session(item),
      )).rows[0]);
    },
    async finish(item: Completion, groupId?: string, ownerId?: string, issues: LinearIssue[] = []): Promise<void> {
      await scoped(async (tx) => {
        await lockState(tx);
        const key = session(item);
        const finished = await tx.query(`
          DELETE FROM sessions.linear_plugin_outbox
           WHERE org_id = $1 AND workspace_id = $2 AND source = $3 AND session_id = $4 AND job_id = $5
          RETURNING job_id`, [...key, item.job_id]);
        // Erase or a newer completion may have removed this exact outbox row.
        if (!finished.rows.length || !groupId || !ownerId || !issues.length) return;
        const existing = await tx.query<{ issue_id: string }>(`
          SELECT issue_id FROM sessions.linear_plugin_contributions
           WHERE org_id = $1 AND workspace_id = $2 AND source = $3 AND session_id = $4`, key);
        const known = new Set(existing.rows.map((row) => row.issue_id));
        const fresh = issues.filter((issue) => !known.has(issue.id)).slice(0, Math.max(0, 3 - known.size));
        for (const issue of fresh) {
          const { rows } = await tx.query<{ revision: number }>(`
            INSERT INTO sessions.linear_plugin_comments AS c (org_id, workspace_id, group_id, issue_id)
              VALUES ($1, $2, $3, $4)
            ON CONFLICT (org_id, workspace_id, group_id, issue_id)
              DO UPDATE SET revision = c.revision + 1
            RETURNING revision`, [...tenant, groupId, issue.id]);
          await tx.query(`
            INSERT INTO sessions.linear_plugin_contributions
              (org_id, workspace_id, source, session_id, group_id, issue_id, owner_id, first_revision, completed_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, [...key, groupId, issue.id, ownerId, rows[0]!.revision, item.completed_at]);
        }
      });
    },
    async tickets(): Promise<LinearIssue[]> {
      return scoped(async (tx) => (await tx.query<LinearIssue>(`
        SELECT issue_id AS id, issue_key AS key, title FROM sessions.linear_plugin_tickets
         WHERE org_id = $1 AND workspace_id = $2 ORDER BY issue_key`, tenant)).rows);
    },
    async saveIndex(issues: LinearIssue[]): Promise<void> {
      // Replace only after a complete provider traversal, in a single transaction.
      await scoped(async (tx) => {
        await tx.query("DELETE FROM sessions.linear_plugin_tickets WHERE org_id = $1 AND workspace_id = $2", tenant);
        await tx.query(`
          INSERT INTO sessions.linear_plugin_tickets (org_id, workspace_id, issue_id, issue_key, title)
          SELECT $1, $2, i.id, i.key, i.title FROM jsonb_to_recordset($3::jsonb) AS i(id uuid, key text, title text)`,
        [...tenant, JSON.stringify(issues)]);
      });
    },
    async takeComment(live: boolean, optedOutUsers: string[]): Promise<LeasedComment | undefined> {
      return scoped(async (tx) => {
        // Charges one external reconciliation attempt per tenant every ten seconds, including retries.
        const permit = await tx.query(`
          INSERT INTO sessions.linear_plugin_budget AS b (org_id, workspace_id, next_attempt_at)
            VALUES ($1, $2, now() + interval '10 seconds')
          ON CONFLICT (org_id, workspace_id) DO UPDATE SET next_attempt_at = excluded.next_attempt_at
            WHERE b.next_attempt_at <= now() RETURNING 1`, tenant);
        if (!permit.rows.length) return undefined;
        const { rows } = await tx.query<Comment>(`
          WITH due AS (
            SELECT c.*, EXISTS (
              SELECT FROM sessions.linear_plugin_erase_receipts AS r
               WHERE (r.org_id, r.workspace_id, r.group_id, r.issue_id) = (c.org_id, c.workspace_id, c.group_id, c.issue_id)
                 AND r.verified_at IS NULL
            ) AS erasure
              FROM sessions.linear_plugin_comments AS c
             WHERE c.org_id = $1 AND c.workspace_id = $2 AND c.verified_revision < c.revision AND c.next_attempt_at <= now()
             ORDER BY erasure DESC, c.next_attempt_at
          ), chosen AS (
            SELECT * FROM due WHERE erasure OR $3::boolean LIMIT 1
          ), leased AS (
            UPDATE sessions.linear_plugin_comments AS c SET next_attempt_at = now() + interval '1 minute'
              FROM chosen AS d WHERE (c.org_id, c.workspace_id, c.group_id, c.issue_id) = (d.org_id, d.workspace_id, d.group_id, d.issue_id)
            RETURNING c.*, d.erasure
          )
          SELECT m.group_id, m.issue_id, m.comment_id, m.revision, m.erasure, stats.sessions, stats.last_completed_on
            FROM leased AS m
            CROSS JOIN LATERAL (
              SELECT count(*)::integer AS sessions,
                     to_char(max(c.completed_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS last_completed_on
                FROM sessions.linear_plugin_contributions AS c
               WHERE (c.org_id, c.workspace_id, c.group_id, c.issue_id) = (m.org_id, m.workspace_id, m.group_id, m.issue_id)
                 AND (NOT m.erasure OR c.published)
                 AND NOT (lower(c.owner_id) = ANY($4::text[]))
            ) AS stats`, [...tenant, live, optedOutUsers]);
        return rows[0] && { ...rows[0], optedOutUsers: [...optedOutUsers] };
      });
    },
    async settle(item: LeasedComment, result: "absent" | "rewritten"): Promise<void> {
      await scoped(async (tx) => {
        await lockState(tx);
        const key = comment(item);
        const settled = await tx.query(`
          WITH pending AS (
            SELECT $8::boolean AND EXISTS (
              SELECT FROM sessions.linear_plugin_contributions AS c
               WHERE (c.org_id, c.workspace_id, c.group_id, c.issue_id) = ($1, $2, $3, $4)
                 AND ($6 = 'absent' OR NOT c.published)
            ) AS remains
          )
          UPDATE sessions.linear_plugin_comments AS m
             SET verified_revision = CASE WHEN p.remains THEN m.verified_revision ELSE $5 END,
                 next_attempt_at = CASE WHEN p.remains THEN now() ELSE m.next_attempt_at END,
                 comment_id = CASE WHEN $6 = 'absent' THEN gen_random_uuid() ELSE m.comment_id END
            FROM pending AS p
           WHERE m.org_id = $1 AND m.workspace_id = $2 AND m.group_id = $3 AND m.issue_id = $4
             AND m.revision = $5 AND m.comment_id = $7
          RETURNING 1`, [...key, item.revision, result, item.comment_id, item.erasure]);
        if (!settled.rows.length) return;
        if (!item.erasure && result === "rewritten") {
          // Only a verified live write publishes the contributions it actually included.
          await tx.query(`
            UPDATE sessions.linear_plugin_contributions SET published = true
             WHERE org_id = $1 AND workspace_id = $2 AND group_id = $3 AND issue_id = $4
               AND first_revision <= $5 AND NOT (lower(owner_id) = ANY($6::text[])) AND NOT published`,
          [...key, item.revision, item.optedOutUsers]);
        }
        await tx.query(`
          UPDATE sessions.linear_plugin_erase_receipts SET verified_at = now(), result = $6
           WHERE org_id = $1 AND workspace_id = $2 AND group_id = $3 AND issue_id = $4 AND revision <= $5 AND verified_at IS NULL`,
        [...key, item.revision, result]);
      });
    },
  };
}
export type LinearStore = ReturnType<typeof linearStore>;
