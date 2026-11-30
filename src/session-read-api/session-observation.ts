/** Deterministic accounting over retained canonical evidence; never model-inferred. */
import { createHash } from "node:crypto";
import { deliveryActivityMs, deliveryUsageEvidence, type DeliveryUsage, type DeliveryUsageCoverage } from "../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import type { CanonicalIdentity } from "./canonical.ts";
import type { CanonicalRows } from "./session-timing-source.ts";

type Row = Record<string, unknown>;
type Status = "measured" | "missing" | "unsupported" | "invalid" | "conflicting" | "unidentified";
export class ObservationInputError extends Error {}
const object = (v: unknown): v is Row => !!v && typeof v === "object" && !Array.isArray(v);
const text = (v: unknown): string | null => typeof v === "string" && v.length > 0 ? v : null;
const MAX_REQUESTS = 50_000;
const MAX_GROUPS = 2_000;
const MAX_EVIDENCE = 1_000;
const fields = ["input", "output", "reasoning", "cacheRead", "cacheCreate"] as const;
export const OBSERVATION_BUCKETS = [...fields, "cacheCreate5m", "cacheCreate1h"] as const;
const bucketCounts = () => Object.fromEntries(OBSERVATION_BUCKETS.map(key => [key, 0])) as Record<typeof OBSERVATION_BUCKETS[number], number>;
type Totals = Record<typeof fields[number], bigint> & {
  cacheCreate5m: bigint | null; cacheCreate1h: bigint | null;
};
const zero = (): Totals => ({ input: 0n, output: 0n, reasoning: 0n, cacheRead: 0n, cacheCreate: 0n,
  cacheCreate5m: 0n, cacheCreate1h: 0n });
const counts = (): Record<Status, number> => ({ measured: 0, missing: 0, unsupported: 0, invalid: 0,
  conflicting: 0, unidentified: 0 });
const decimal = (totals: Totals) => Object.fromEntries(Object.entries(totals).map(([k, v]) => [k, v === null ? null : v.toString()]));
function add(totals: Totals, usage: DeliveryUsage, counters: DeliveryUsageCoverage): void {
  for (const f of fields) if (counters[f]) totals[f] += usage[f];
  for (const f of ["cacheCreate5m", "cacheCreate1h"] as const) {
    // No cache writes is a complete zero split, even when upstream omitted TTLs.
    const value = usage[f] ?? (usage.cacheCreate === 0n && counters.cacheCreate ? 0n : null);
    totals[f] = totals[f] === null || value === null ? null : totals[f]! + value;
  }
}
function dimension(value: unknown): string | null {
  const result = text(value);
  if (result && (result.length > 512 || /[\u0000-\u001f\u007f]/u.test(result)))
    throw new ObservationInputError("dimension_invalid");
  return result;
}
function checkScope(row: Row, identity: CanonicalIdentity, sessionField = "session_id") {
  if (row.source !== identity.source || row[sessionField] !== identity.sessionId ||
    (row.org_id !== undefined && row.org_id !== identity.orgId) ||
    (row.workspace_id !== undefined && row.workspace_id !== identity.workspaceId))
    throw new ObservationInputError("scope_mismatch");
}
interface Request {
  at: string;
  blobs: Set<string>;
  models: Set<string>;
  providers: Set<string>;
  identified: boolean;
}
interface Group {
  day: string; model: string | null; provider: string | null;
  requests: Record<Status, number>; counterRequests: ReturnType<typeof bucketCounts>; tokens: Totals; reportedCost: bigint; priced: number;
}

/** Half-open UTC window. Native event time, never the upload or analysis time. */
export function observationWindow(since?: string, until?: string) {
  const parse = (value: string | undefined): string | null => {
    if (value === undefined) return null;
    if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z$/u.test(value) || !Number.isFinite(Date.parse(value)))
      throw new ObservationInputError("window_invalid");
    const normalized = new Date(value).toISOString();
    if (normalized.slice(0, 19) !== value.slice(0, 19)) throw new ObservationInputError("window_invalid");
    return normalized;
  };
  const start = parse(since), end = parse(until);
  if (start && end && start >= end) throw new ObservationInputError("window_invalid");
  return { since: start, until: end };
}

/**
 * No transcript text, tool arguments, raw usage blobs or credentials enter the response.
 * Request IDs group copies across delivery origins. Conflicts are excluded and counted.
 * Without an upstream request ID Claude is uncovered, not a fabricated billable request.
 */
export function sessionObservation(identity: CanonicalIdentity, snapshot: CanonicalRows,
  window = observationWindow()) {
  const requests = new Map<string, Request>();
  const seenEvents = new Map<string, string>();
  const delegations = new Map<string, { childSessionId: string | null; identityStatus: string | null }>();
  const commits = new Map<string, { sha: string; reverted: boolean | null }>();
  let legacyEvents = 0;
  for (const { table, row } of snapshot.rows) {
    if (table === "session_relationships") {
      checkScope(row, identity, "parent_session_id");
      const key = dimension(row.relationship_uid);
      if (row.relationship === "delegated" && key) {
        const value = { childSessionId: dimension(row.child_session_id), identityStatus: dimension(row.identity_status) };
        if (delegations.has(key) && JSON.stringify(delegations.get(key)) !== JSON.stringify(value))
          throw new ObservationInputError("relationship_conflict");
        delegations.set(key, value);
      }
    } else if (table === "session_commit_links" || table === "session_outcomes") {
      checkScope(row, identity);
      const sha = text(row.commit_sha)?.toLowerCase();
      if (sha && /^[0-9a-f]{7,64}$/u.test(sha)) {
        const previous = commits.get(sha);
        const reverted = typeof row.reverted === "boolean" ? row.reverted : null;
        // A recorded reversion wins; an ordinary commit link cannot erase it.
        commits.set(sha, { sha, reverted: previous?.reverted === true || reverted === true ? true : reverted ?? previous?.reverted ?? null });
      }
    } else if (table === "convergence_events") {
      checkScope(row, identity);
      if (row.actor_role !== "assistant" && row.type !== "assistant") continue;
      if (row.kind !== "session_event") { legacyEvents++; continue; }
      const record = object(row.record) ? row.record : {};
      const payload = object(record.payload) ? record.payload : null;
      if (!payload) { legacyEvents++; continue; }
      if (deliveryActivityMs(payload) === null) throw new ObservationInputError("native_time_missing");
      const eventId = dimension(row.event_id), machine = dimension(row.machine_id);
      const at = text(row.ts);
      if (!eventId || !machine || !at || !Number.isFinite(Date.parse(at))) throw new ObservationInputError("event_invalid");
      // Keep microseconds for window filtering rather than rounding a boundary into the window.
      const canonicalAt = at.replace(" ", "T").replace(/\+00(?::00)?$/u, "Z");
      if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$/u.test(canonicalAt)) throw new ObservationInputError("event_time_invalid");
      const timeKey = (v: string) => v.replace(/(?:\.(\d+))?Z$/u, (_m, f) => `.${(f ?? "").padEnd(6, "0")}Z`);
      const requestId = dimension(payload.request_id) ?? dimension(payload.provider_message_id) ?? dimension(payload.request_span);
      const messageId = dimension(payload.message_id);
      const identified = requestId !== null || (identity.source !== "claude" && messageId !== null);
      const key = JSON.stringify([requestId ? (payload.request_id ? "request" : payload.provider_message_id ? "provider" : "span") : "message",
        requestId ?? messageId ?? JSON.stringify([machine, eventId])]);
      const blob = text(payload.token_json);
      const model = dimension(row.model), provider = dimension(row.provider);
      const eventKey = JSON.stringify([machine, row.kind, eventId, canonicalAt]);
      const digest = createHash("sha256").update(JSON.stringify([key, blob, model, provider])).digest("hex");
      const priorEvent = seenEvents.get(eventKey);
      if (priorEvent && priorEvent !== digest) throw new ObservationInputError("event_conflict");
      if (priorEvent) continue;
      seenEvents.set(eventKey, digest);
      const existing = requests.get(key);
      const request: Request = existing ?? { at: timeKey(canonicalAt), blobs: new Set(), models: new Set(), providers: new Set(), identified };
      if (timeKey(canonicalAt) < request.at) request.at = timeKey(canonicalAt);
      if (blob !== null) request.blobs.add(blob);
      if (model) request.models.add(model);
      if (provider) request.providers.add(provider);
      requests.set(key, request);
      if (requests.size > MAX_REQUESTS) throw new ObservationInputError("request_bound");
    }
    if (delegations.size > MAX_EVIDENCE || commits.size > MAX_EVIDENCE) throw new ObservationInputError("evidence_bound");
  }
  const groups = new Map<string, Group>();
  const coverage = counts(), tokens = zero();
  const counterRequests = bucketCounts();
  let missingCoreCounters = 0, modelessRequests = 0;
  let reportedCost = 0n, priced = 0;
  for (const request of requests.values()) {
    const boundary = (v: string) => v.replace(/\.(\d{3})Z$/u, (_m, f) => `.${f}000Z`);
    if ((window.since && request.at < boundary(window.since)) || (window.until && request.at >= boundary(window.until))) continue;
    const model = request.models.size === 1 ? [...request.models][0]! : null;
    const provider = request.providers.size === 1 ? [...request.providers][0]! : null;
    const evidence = deliveryUsageEvidence(identity.source, [...request.blobs][0] ?? null);
    const status: Status = !request.identified ? "unidentified" : request.blobs.size > 1 || request.models.size > 1 || request.providers.size > 1 ? "conflicting" : evidence.status;
    const day = request.at.slice(0, 10), key = JSON.stringify([day, model, provider]);
    const group = groups.get(key) ?? { day, model, provider, requests: counts(), counterRequests: bucketCounts(), tokens: zero(), reportedCost: 0n, priced: 0 };
    coverage[status]++; group.requests[status]++;
    if (status === "measured" && evidence.usage && evidence.counters) {
      add(tokens, evidence.usage, evidence.counters);
      add(group.tokens, evidence.usage, evidence.counters);
      for (const f of OBSERVATION_BUCKETS) if (evidence.counters[f]) { counterRequests[f]++; group.counterRequests[f]++; }
      if (!evidence.counters?.input || !evidence.counters?.output) missingCoreCounters++;
      if (!model) modelessRequests++;
      if (evidence.usage.costUsdMicros !== null) {
        priced++; group.priced++;
        reportedCost += evidence.usage.costUsdMicros;
        group.reportedCost += evidence.usage.costUsdMicros;
      }
    }
    groups.set(key, group);
    if (groups.size > MAX_GROUPS) throw new ObservationInputError("group_bound");
  }
  const cost = (value: bigint, known: number, statuses: Record<Status, number>) => ({
    basis: "provider_reported" as const,
    knownRequests: known,
    knownSubtotalUsdMicros: known > 0 ? value.toString() : null,
    totalUsdMicros: legacyEvents === 0 && known > 0 && known === Object.values(statuses).reduce((a, b) => a + b, 0) ? value.toString() : null,
  });
  return {
    schema: "agent-relay.session-observation.v1" as const,
    organizationId: identity.orgId, workspaceId: identity.workspaceId, source: identity.source, sessionId: identity.sessionId, window,
    accounting: { inputExcludesCache: true, reasoningMayBeIncludedInOutput: true,
      pricingEngine: null, pricingSnapshotSha256: null },
    coverage: { requests: coverage, counterRequests, missingCoreCounters, modelessRequests, legacyAssistantEvents: legacyEvents,
      complete: legacyEvents === 0 && missingCoreCounters === 0 && coverage.measured > 0 && Object.entries(coverage).every(([k, v]) => k === "measured" || v === 0) },
    tokens: decimal(tokens), cost: cost(reportedCost, priced, coverage),
    days: [...groups.values()].sort((a, b) => JSON.stringify([a.day, a.model, a.provider]).localeCompare(JSON.stringify([b.day, b.model, b.provider])))
      .map(g => ({ day: g.day, model: g.model, provider: g.provider, requests: g.requests, counterRequests: g.counterRequests, tokens: decimal(g.tokens), cost: cost(g.reportedCost, g.priced, g.requests) })),
    // These are session-wide evidence, not outcomes ascribed to the window's spend.
    attribution: { scope: "session" as const, relaySpawnJoin: "unavailable" as const,
      delegations: [...delegations.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([relationshipId, value]) => ({ relationshipId, ...value })) },
    outcomes: { scope: "session" as const, verifiedSuccess: null, commits: [...commits.values()].sort((a, b) => a.sha.localeCompare(b.sha)) },
  };
}

export type SessionObservation = ReturnType<typeof sessionObservation>;

/** Roll up an explicitly supplied set, never claim it covers an entire workspace. */
export type ObservationRollupInput = Pick<SessionObservation, "schema" | "organizationId" | "workspaceId" | "source" | "sessionId" | "window" | "days"> & { coverage: Pick<SessionObservation["coverage"], "requests" | "counterRequests" | "complete"> };

export function rollupObservations(reports: readonly ObservationRollupInput[]) {
  if (reports.length === 0 || reports.length > 10_000) throw new ObservationInputError("report_bound");
  const window = reports[0]!.window;
  if (!window.since || !window.until) throw new ObservationInputError("rollup_window_required");
  const seen = new Map<string, string>();
  const coverage = counts(), counterRequests = bucketCounts();
  const months = new Map<string, { month: string; source: string; model: string | null; provider: string | null;
    requests: Record<Status, number>; counterRequests: ReturnType<typeof bucketCounts>; tokens: Totals; cost: bigint; costKnown: boolean }>();
  let complete = true;
  for (const report of reports) {
    if (report.schema !== "agent-relay.session-observation.v1" || JSON.stringify(report.window) !== JSON.stringify(window) || report.organizationId !== reports[0]!.organizationId || report.workspaceId !== reports[0]!.workspaceId)
      throw new ObservationInputError("rollup_window_mismatch");
    const key = JSON.stringify([report.source, report.sessionId]);
    const digest = JSON.stringify([report.coverage.requests, report.coverage.counterRequests, report.coverage.complete, report.days]);
    const previous = seen.get(key);
    if (previous && previous !== digest) throw new ObservationInputError("report_conflict");
    if (previous) continue;
    seen.set(key, digest);
    complete &&= report.coverage.complete;
    for (const status of Object.keys(coverage) as Status[]) coverage[status] += report.coverage.requests[status];
    for (const field of OBSERVATION_BUCKETS) counterRequests[field] += report.coverage.counterRequests[field];
    for (const day of report.days) {
      const month = day.day.slice(0, 7);
      const groupKey = JSON.stringify([month, report.source, day.model, day.provider]);
      const group = months.get(groupKey) ?? { month, source: report.source, model: day.model, provider: day.provider,
        requests: counts(), counterRequests: bucketCounts(), tokens: zero(), cost: 0n, costKnown: true };
      for (const status of Object.keys(coverage) as Status[]) group.requests[status] += day.requests[status];
      for (const field of OBSERVATION_BUCKETS) group.counterRequests[field] += day.counterRequests[field];
      for (const field of fields) group.tokens[field] += BigInt(day.tokens[field]!);
      for (const field of ["cacheCreate5m", "cacheCreate1h"] as const) {
        const value = day.tokens[field];
        group.tokens[field] = group.tokens[field] === null || value === null ? null : group.tokens[field]! + BigInt(value!);
      }
      if (day.cost.knownSubtotalUsdMicros !== null) group.cost += BigInt(day.cost.knownSubtotalUsdMicros);
      if (day.cost.totalUsdMicros === null) group.costKnown = false;
      months.set(groupKey, group);
      if (months.size > 10_000) throw new ObservationInputError("group_bound");
    }
  }
  return {
    schema: "agent-relay.observation-rollup.v1" as const, scope: "supplied_sessions" as const,
    organizationId: reports[0]!.organizationId, workspaceId: reports[0]!.workspaceId, sessions: seen.size, window, coverage: { requests: coverage, counterRequests, complete },
    months: [...months.values()].sort((a, b) => JSON.stringify([a.month, a.source, a.model, a.provider]).localeCompare(JSON.stringify([b.month, b.source, b.model, b.provider])))
      .map(g => ({ month: g.month, source: g.source, model: g.model, provider: g.provider,
        requests: g.requests, counterRequests: g.counterRequests, tokens: decimal(g.tokens), reportedCostUsdMicros: g.costKnown ? g.cost.toString() : null })),
  };
}
