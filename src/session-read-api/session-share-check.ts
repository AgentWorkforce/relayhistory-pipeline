/**
 * GET /v1/sessions/:sessionId/share-check (READ_API_SESSION_SHARE_CHECK_ENABLED, self-host service only, default
 * off): whether the verified caller may share exactly this session by link, asked at creation and on every read.
 *
 * The decision is SQL's (sessions.session_share_check_for, migration 20261216060000): a live pointer, no erase,
 * fence, tombstone or deselection under any id form, and the owner-only erase's own ownership proof. Org, workspace
 * and user reach it only as transaction-local settings bound from the verified token, never as arguments. One READ
 * ONLY transaction, one snapshot, no lock.
 *
 * Anything but a known verdict throws, and the route answers 503: never eligible, and never `not_found` either.
 */
import type { TenantRunner } from "./liveness.ts";

export const SHARE_CHECK_USER_SQL = "SELECT set_config('bulls96_read.user_id', $1, true)";
export const SHARE_CHECK_SQL = "SELECT sessions.session_share_check_for($1,$2,$3,$4::timestamptz) AS verdict";

export type ShareCheckVerdict = "eligible" | "not_owner" | "multiple_owners" | "not_found";
const VERDICTS: readonly string[] = ["eligible", "not_owner", "multiple_owners", "not_found"] satisfies ShareCheckVerdict[];

/** Ownership could not be proven either way. The name is the only thing logged. */
export class ShareCheckUnprovable extends Error {
  constructor() {
    super("session ownership could not be proven");
    this.name = "share_check_unprovable";
  }
}

/**
 * When the session's oldest stored line was received, for a reset of the caller's uploads: an ISO time, "infinity" (the
 * lines are not read yet), "-infinity" (a line has no readable time), or absent (they never will be: first activity).
 */
export type OldestLine = string;
export type SessionShareCheck = (key: { orgId: string; workspaceId: string; userId: string; source: string; sessionId: string }, oldest?: OldestLine) => Promise<ShareCheckVerdict>;

/** Who proves ownership: the SQL ledger (this route), or the stored lines themselves (share-transcript only). */
export type ShareCheckBasis = "ledger" | "objects";

export function sqlSessionShareCheck(run: TenantRunner, basis: ShareCheckBasis = "ledger"): SessionShareCheck {
  return async ({ orgId, workspaceId, userId, source, sessionId }, oldest) => {
    const { rows } = await run(orgId, workspaceId, async (q) => {
      await q.query(SHARE_CHECK_USER_SQL, [userId]);
      return q.query<{ verdict: unknown }>(SHARE_CHECK_SQL, [source, sessionId, basis, oldest ?? null]);
    });
    const verdict = rows.length === 1 ? rows[0]!.verdict : undefined;
    if (typeof verdict !== "string" || !VERDICTS.includes(verdict)) throw new ShareCheckUnprovable();
    return verdict as ShareCheckVerdict;
  };
}

/**
 * The check, and then the S3 ledger's fence where this service can read it: a deselection can be known to only one of the
 * two. The fence is asked for the id as given; the SQL check covers every alias of it.
 */
export function fencedSessionShareCheck(check: SessionShareCheck, fenced: (key: Parameters<SessionShareCheck>[0]) => Promise<{ withdrawn: boolean }>): SessionShareCheck {
  return async (key, oldest) => {
    const verdict = await check(key, oldest);
    return verdict === "eligible" && (await fenced(key)).withdrawn ? "not_found" : verdict;
  };
}

/**
 * Whether the service may serve the route: the flag is exactly "true" AND this process is told, explicitly, that
 * ingest runs the SQL ledger (INGEST_LEDGER=sql, from the same deployment setting as ingest). With INGEST_LEDGER=s3
 * another user's accepted claim never reaches SQL, so the proof could name a sole owner who is not one; the owner
 * erase is refused there for the same reason. Unset is refused too: ingest's own default (sql) proves nothing here.
 */
export function shareCheckWiring(env: Record<string, string | undefined>, flag: string): "off" | "on" | "ledger_unproven" {
  if (env[flag] !== "true") return "off";
  return env.INGEST_LEDGER === "sql" ? "on" : "ledger_unproven";
}
