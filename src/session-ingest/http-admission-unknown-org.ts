/**
 * INGEST_HTTP_ADMISSION_UNKNOWN_ORGS=refuse: the Worker's HTTP upload admission refuses an org with NO SQL upload-ledger
 * state (Neon exit, "new orgs never buffer"). DEFAULT OFF: unset or empty admits as before; any other value than
 * "refuse" throws, which the Worker turns into 503 `not_configured` (a safety switch that cannot be read is never
 * silently off).
 *
 * Why. An org's first buffered SQL admission commits it to the long per-org drain (FULL backfill, export, marker,
 * drain) before it can reach the canonical S3 path. An org with no SQL state at all can instead go straight to the direct
 * path: its desktops are given upload-inbox credentials (Cloud's ready mode), and its fence-authority marker can be
 * written by the empty-ledger marker path, whose proof is EXACTLY this check's predicate
 * (supabase/migrations/20261221010000_ingest_org_ledger_state.sql = fence-authority-marker.ts MARKER_EMPTY_ORGS_SQL).
 * Refusing such an org here keeps it empty by construction: nothing else admits a new org into SQL.
 *
 * Refusal: the same retryable 503 `delivery_unavailable` as INGEST_HTTP_ADMISSION_STOPPED_ORGS (HttpAdmissionStopped,
 * Retry-After 300), on the same entries and at the same point: after identity, before the body is parsed and before any
 * ledger call. A desktop keeps the batch and retries; once Cloud hands its workspace direct-upload credentials it puts
 * the batch in the inbox instead. An org that has ANY SQL state (a batch, a stage intent, a lazy slot, a revision, an
 * ownership row, a deletion or a reset) is admitted exactly as before. That includes an org whose first SQL row is a
 * control, so no org is ever left with neither path.
 *
 * Rollout order (each a separate approval): the migration applied; Cloud's direct-upload credentials for every
 * workspace of every empty-ledger org, verified; the admission queue drained; then this flag. Turning it off restores
 * today's admission at once.
 *
 * Cost: one indexed EXISTS probe per admission for an org not yet known to have state. A TRUE answer is cached per
 * isolate for KNOWN_TTL_MS: an org with state stays admitted. A FALSE answer is never cached, so an org whose first
 * control lands (or that the operator backfills) is admitted on its next request. The probe runs over Hyperdrive
 * (TCP), not a fetch subrequest, so it does not consume the Worker's subrequest budget.
 */
import type { SqlRun } from "./ledger-sql.ts";

export const HTTP_ADMISSION_UNKNOWN_ORGS_VAR = "INGEST_HTTP_ADMISSION_UNKNOWN_ORGS";
/** How long an org known to have SQL state is remembered per isolate. */
export const KNOWN_TTL_MS = 10 * 60_000;
const KNOWN_MAX = 10_000;
/** The isolate's memory of orgs known to have SQL state (the Worker builds its app per request). */
const ISOLATE_KNOWN = new Map<string, number>();

/** True when unknown orgs are refused. Throws on any value but unset, empty or exactly "refuse". */
export function httpAdmissionRefusesUnknownOrgs(raw: string | undefined): boolean {
  if (raw === undefined || raw.trim() === "") return false;
  if (raw === "refuse") return true;
  throw new Error(`session ingest: ${HTTP_ADMISSION_UNKNOWN_ORGS_VAR} must be "refuse" or unset`);
}

/** sessions.ingest_org_has_ledger_state over the ingest role's connection. A non-boolean answer throws (fail closed). */
export function sqlOrgHasLedgerState(run: SqlRun): (orgId: string) => Promise<boolean> {
  return async (orgId) => {
    const { rows } = await run("SELECT sessions.ingest_org_has_ledger_state($1::jsonb) AS v", [JSON.stringify({ orgId })]);
    const v = rows[0]?.v;
    if (typeof v !== "boolean") throw new Error("session ingest: org ledger state unreadable");
    return v;
  };
}

/**
 * The refusal predicate for app.ts: true when the org must be refused (no SQL state). Remembers known orgs per isolate;
 * a store error propagates, so the request fails closed as a 503 rather than admitting an org it could not check.
 */
export function unknownOrgRefusal(hasState: (orgId: string) => Promise<boolean>, now: () => number = Date.now,
  known: Map<string, number> = ISOLATE_KNOWN): (orgId: string) => Promise<boolean> {
  return async (orgId) => {
    const at = known.get(orgId);
    if (at !== undefined && now() - at < KNOWN_TTL_MS) return false;
    if (await hasState(orgId)) {
      if (known.size >= KNOWN_MAX) known.clear();
      known.set(orgId, now());
      return false;
    }
    known.delete(orgId);
    return true;
  };
}
