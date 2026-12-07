/**
 * `GET /v1/sessions/:id/turns` and `/metadata` from the session's canonical S3
 * objects (canonical.ts canonicalSnapshot, which merges the legacy Neon export
 * with live relay turns: canonical-turns.ts), shaped exactly as relayhistory
 * lib/turns.ts listConversationTurns / getSessionMetadata answer from Neon
 * `sessions.conversation_turns`. No Neon, no ClickHouse.
 *
 * Exactness, or a TurnsInputError the route turns into a 501 (Cloud reads relayhistory):
 *   - every harness scope read must carry the export's legacy coverage marker
 *     (`turns_unknown`): without it Neon may hold turns S3 has never seen. A
 *     self-host deployment that never had a Neon source says so with
 *     READ_API_TURNS_ASSUME_NO_LEGACY=true (service-canonical.ts) and is served
 *     its canonical turns without the marker;
 *   - an exported string the export had to cut (`turns_truncated`);
 *   - with `source`, a live row whose public attribution needs Neon's event
 *     tables (an untagged turn stored under its owner) (`turns_attribution`).
 * Rows are de-duplicated by Neon row id across harness scopes (an unattributed
 * legacy turn is exported under every source of its session) and ordered as
 * relayhistory orders them (turn_index, workspace, stored source, id).
 */
import { comparePublicTurnRows } from "../shared/legacy-turn-source.ts";
import { NEON_FREE_FOR_READ_SQL } from "../shared/never-in-neon.ts";
import { CANONICAL_SCOPE_POINTER_LIMIT, CanonicalReadError, canonicalTurnsProofGeneration, type CanonicalIdentity, type CanonicalPointer } from "./canonical.ts";
import type { TenantRunner } from "./liveness.ts";
import { SESSION_POINTER_COLUMNS, sqlCanonicalPointer, type CanonicalRows } from "./session-timing-source.ts";

export class TurnsInputError extends Error {
  constructor(readonly reason: string) {
    super("turns input refused");
    this.name = "TurnsInputError";
  }
}

/** Harnesses with a pointer for this session id (canonical or raw), live and total counts. Bounded. */
export const SESSION_HARNESSES_SQL = `SELECT p.harness,
       count(*)::int AS pointers,
       (count(*) FILTER (WHERE p.deleted_at IS NULL))::int AS live
  FROM sessions.session_index AS p
 WHERE p.org_id = $1 AND p.workspace_id = $2
   AND (coalesce(p.canonical_session_id, p.session_id) = $3 OR p.session_id = $3)
 GROUP BY p.harness
 ORDER BY p.harness
 LIMIT 5`;
/** Each scope read may hold up to 16 MiB; four bound one request well inside the Worker memory limit. */
export const MAX_TURN_HARNESSES = 4;

export interface HarnessState {
  harness: string;
  pointers: number;
  live: number;
}

export function sqlSessionHarnesses(run: TenantRunner) {
  return async (scope: { orgId: string; workspaceId: string; sessionId: string }): Promise<HarnessState[]> => {
    const { rows } = await run(scope.orgId, scope.workspaceId, (q) =>
      q.query<HarnessState>(SESSION_HARNESSES_SQL, [scope.orgId, scope.workspaceId, scope.sessionId]),
    );
    return rows.map((r) => ({ harness: String(r.harness), pointers: Number(r.pointers), live: Number(r.live) }));
  };
}

export interface TurnSnapshotProof {
  source: string;
  generation: string;
}

const TURN_PROOF_POINTER_LIMIT = MAX_TURN_HARNESSES * CANONICAL_SCOPE_POINTER_LIMIT + 1;
/** Read the census result and the current pointers in one database statement snapshot. */
export const TURNS_NEON_FREE_PROOF_SQL = `
WITH pointers AS (
  SELECT ${SESSION_POINTER_COLUMNS}, p.manifest_etag
  FROM sessions.session_index AS p
  WHERE p.org_id = $3 AND p.workspace_id = $1
    AND (coalesce(p.canonical_session_id, p.session_id) = $2 OR p.session_id = $2)
    AND p.deleted_at IS NULL AND ($4::text IS NULL OR p.harness = $4)
  LIMIT ${TURN_PROOF_POINTER_LIMIT}
)
SELECT proof.free, (
  SELECT coalesce(jsonb_agg(to_jsonb(p) || jsonb_build_object('revision', p.revision::text)), '[]'::jsonb)
  FROM pointers AS p
) AS pointers
FROM (${NEON_FREE_FOR_READ_SQL}) AS proof`;

/** Tighten the current transaction's SQL limit without extending a shorter role default. */
export const TURNS_PROOF_TIMEOUT_SQL = `SELECT set_config('statement_timeout', least(
  $1::integer, coalesce(nullif((SELECT setting::integer FROM pg_catalog.pg_settings WHERE name = 'statement_timeout'), 0), $1::integer)
)::text, true)`;

export function sqlTurnsNeonFree(run: TenantRunner) {
  return async (
    scope: Omit<CanonicalIdentity, "source">,
    source: string | undefined,
    observed: readonly TurnSnapshotProof[],
    budget: { signal: AbortSignal; deadline: number },
  ): Promise<boolean> => {
    const { signal, deadline } = budget;
    signal.throwIfAborted();
    let proof;
    try {
      const { rows } = await run(scope.orgId, scope.workspaceId, async (q) => {
        signal.throwIfAborted();
        const remaining = Math.floor(deadline - performance.now());
        if (remaining < 1) throw new CanonicalReadError("deadline");
        await q.query(TURNS_PROOF_TIMEOUT_SQL, [remaining]);
        signal.throwIfAborted();
        if (performance.now() >= deadline) throw new CanonicalReadError("deadline");
        return q.query<{ free: boolean; pointers: Record<string, unknown>[] }>(
          TURNS_NEON_FREE_PROOF_SQL, [scope.workspaceId, scope.sessionId, scope.orgId, source ?? null],
        );
      });
      proof = rows[0];
    } catch (error) {
      // A Worker rollout or migration rollback may leave the proof RPC or
      // its column grant unavailable. Legacy coverage is checked separately.
      const code = (error as { code?: string } | null)?.code;
      if (code === "42883" || code === "42501") return false;
      if (code === "57014") throw new CanonicalReadError("deadline");
      throw error;
    }
    signal.throwIfAborted();
    if (performance.now() >= deadline) throw new CanonicalReadError("deadline");
    if (proof?.free !== true || !Array.isArray(proof.pointers) || proof.pointers.length >= TURN_PROOF_POINTER_LIMIT) return false;
    const bySource = new Map<string, CanonicalPointer[]>();
    for (const row of proof.pointers) {
      const pointer = sqlCanonicalPointer(row);
      const group = bySource.get(pointer.harness) ?? [];
      group.push(pointer);
      bySource.set(pointer.harness, group);
    }
    return bySource.size === observed.length && observed.every(({ source: harness, generation }) =>
      canonicalTurnsProofGeneration(bySource.get(harness) ?? [], { ...scope, source: harness }) === generation,
    );
  };
}

export interface TurnResponse {
  id: string;
  sessionId: string;
  sessionOwner: string;
  turnIndex: number;
  role: string;
  content: string;
  actorName: string;
  actorRole: string;
  metadata: unknown;
  ts: string;
}
export interface MetadataResponse {
  nativeCli: string | null;
  nativeResumeId: string | null;
  sessionOwner: string;
  originNode: string | null;
}

const EXPORT_TRUNCATION = "[neon-s3-sync: truncated ";
function truncated(value: unknown): boolean {
  if (typeof value === "string") return value.includes(EXPORT_TRUNCATION);
  if (Array.isArray(value)) return value.some(truncated);
  if (value && typeof value === "object") return Object.entries(value).some(([k, v]) => truncated(k) || truncated(v));
  return false;
}

/**
 * Postgres `timestamptz` text (to_jsonb: `2026-11-05T12:00:00.123456+00:00`) or ISO
 * (live: `...123Z`) as the JSON a JS Date gives: milliseconds, truncated, `Z`.
 */
export function neonTs(value: unknown): string {
  const m = typeof value === "string" ? /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}(?::?\d{2})?)$/u.exec(value) : null;
  if (!m) throw new TurnsInputError("ts");
  const ms = ((m[3] ?? "") + "000").slice(0, 3);
  const zone = m[4] === "Z" ? "Z" : m[4]!.length === 3 ? `${m[4]}:00` : m[4]!.includes(":") ? m[4]! : `${m[4]!.slice(0, 3)}:${m[4]!.slice(3)}`;
  const at = new Date(`${m[1]}T${m[2]}.${ms}${zone}`);
  if (Number.isNaN(at.getTime())) throw new TurnsInputError("ts");
  return at.toISOString();
}

const isLive = (row: Record<string, unknown>) => typeof row.live_revision === "string";

/** relayhistory's public attribution of a live row, when it needs no Neon event table; else null. */
function liveAttribution(row: Record<string, unknown>): string | null {
  const meta = row.metadata as Record<string, unknown>;
  for (const key of ["nativeCli", "source"]) if (typeof meta?.[key] === "string" && (meta[key] as string).length > 0) return meta[key] as string;
  if (row.source !== "" && row.source !== row.session_owner) return String(row.source);
  return null;
}

/**
 * The turn rows of a session in one workspace from its harness snapshots, with
 * relayhistory's `source` selection when given. Throws TurnsInputError.
 */
export function turnRows(identity: Omit<CanonicalIdentity, "source">, snapshots: Array<{ harness: string; snapshot: CanonicalRows }>, source: string | undefined, options: { assumeNoLegacy?: boolean } = {}): Record<string, unknown>[] {
  const candidates: Record<string, unknown>[] = [];
  for (const { harness, snapshot } of snapshots) {
    if (!snapshot.legacyCoverage && !options.assumeNoLegacy) throw new TurnsInputError("turns_unknown");
    for (const { table, row } of snapshot.rows) {
      if (table !== "conversation_turns") continue;
      if (row.session_id !== identity.sessionId || row.workspace_id !== identity.workspaceId || row.org_id !== identity.orgId) throw new TurnsInputError("turn_scope");
      if (truncated(row.content) || truncated(row.metadata) || truncated(row.session_owner) || truncated(row.actor_name)) throw new TurnsInputError("turns_truncated");
      if (source !== undefined) {
        if (harness !== source) continue;
        if (isLive(row) && liveAttribution(row) !== source) throw new TurnsInputError("turns_attribution");
      }
      candidates.push(row);
    }
  }
  return mergeTurnRows(candidates);
}

/** Merge already validated public turn rows. Live (including owner-buffered) wins by revision. */
export function mergeTurnRows(rows: Record<string, unknown>[]): Record<string, unknown>[] {
  const byId = new Map<string, Record<string, unknown>>();
  for (const row of rows) {
    const id = String(row.id);
    const prior = byId.get(id);
    // The same Neon row exported under two sources is one row; a live record shares its Neon id.
    if (!prior || (isLive(row) && (!isLive(prior) || BigInt(String(row.live_revision)) > BigInt(String(prior.live_revision))))) byId.set(id, row);
  }
  // Neon holds one row per (workspace, stored source, turn_index); a live record of a key wins.
  const byKey = new Map<string, Record<string, unknown>>();
  for (const row of byId.values()) {
    const key = JSON.stringify([row.workspace_id, row.legacy_stored_source ?? row.source, Number(row.turn_index)]);
    const prior = byKey.get(key);
    if (!prior || (isLive(row) && (!isLive(prior) || BigInt(String(row.live_revision)) > BigInt(String(prior.live_revision))))) byKey.set(key, row);
  }
  return [...byKey.values()].sort(comparePublicTurnRows);
}

export function turnsResponse(rows: Record<string, unknown>[]): TurnResponse[] {
  return rows.map((r) => {
    if (!r.metadata || typeof r.metadata !== "object" || Array.isArray(r.metadata)) throw new TurnsInputError("metadata");
    return {
      id: String(r.id),
      sessionId: String(r.session_id),
      sessionOwner: String(r.session_owner),
      turnIndex: Number(r.turn_index),
      role: String(r.role),
      content: String(r.content),
      actorName: String(r.actor_name),
      actorRole: String(r.actor_role),
      metadata: r.metadata,
      ts: neonTs(r.ts),
    };
  });
}

/** relayhistory getSessionMetadata: rows by turn_index DESC, then workspace, source, id ASC; null when none. */
export function metadataResponse(rows: Record<string, unknown>[]): MetadataResponse | null {
  if (!rows.length) return null;
  const ordered = [...rows].sort((a, b) => Number(b.turn_index) - Number(a.turn_index) || comparePublicTurnRows({ ...a, turn_index: 0 }, { ...b, turn_index: 0 }));
  const first = (key: string): string | null => {
    for (const r of ordered) {
      const m = r.metadata;
      if (!m || typeof m !== "object" || Array.isArray(m)) continue;
      const v = (m as Record<string, unknown>)[key];
      if (typeof v === "string" && v.length > 0) return v;
    }
    return null;
  };
  return { nativeCli: first("nativeCli"), nativeResumeId: first("nativeResumeId"), sessionOwner: String(ordered[0]!.session_owner), originNode: first("originNode") };
}
