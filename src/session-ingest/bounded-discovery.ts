/**
 * Plan probes from an existing durable inventory of finite, named upload keys.
 * Notifications are not an input and cannot replace this recovery schedule.
 * The caller must persist the cursor and probe starts outside the consumer
 * restore domain, execute probes, verify object identity, and durably enqueue
 * positives. Expired grants with possible in-flight writes remain in inventory.
 *
 * A ready plan proves only that its declared capacity and scheduling envelope
 * can cover the supplied inventory. It is not a measured discovery bound: PUT
 * response ordering, probe outcomes, retries, clock error, failover and enqueue
 * time still need independent evidence. A blocked plan must stop new grants.
 * Valid inventories still return fair probes; malformed inventory or cursor
 * requires independent repair before it can be dispatched safely.
 */

export interface DiscoveryKey {
  tenantId: string;
  originId: string;
  objectKey: string;
  grantIds: readonly string[];
  issuedAtMs: number;
  lastProbeStartedAtMs: number | null;
  lastProbeOutcome: "absent" | "uncertain" | "none";
}

export interface DiscoveryCursor {
  tenantAfter: string | null;
  originAfterByTenant: Readonly<Record<string, string>>;
}

export interface ProbeCapacity {
  startsPerSecond: number;
  concurrent: number;
  /** Reserved starts that can be dispatched together at a due-time burst. */
  burstStarts: number;
}

export interface DiscoveryEnvelope {
  periodMs: number;
  maxLookupMs: number;
  maxInterruptionMs: number;
  maxPutResponseDelayMs: number;
  maxAttemptsPerLookup: number;
  global: ProbeCapacity;
  tenants: Readonly<Record<string, ProbeCapacity>>;
  maxDispatch: number;
}

export type DiscoveryBlock =
  | "invalid_input" | "duplicate_key" | "timing_envelope" | "capacity"
  | "coverage_gap" | "uncertain_probe" | "dispatch_backlog";

export interface DiscoveryProbe {
  tenantId: string;
  originId: string;
  objectKey: string;
  grantIds: readonly string[];
  dueAtMs: number;
}

export interface DiscoveryPlan {
  status: "ready" | "blocked";
  reasons: readonly DiscoveryBlock[];
  probes: readonly DiscoveryProbe[];
  nextCursor: DiscoveryCursor | null;
  requiredGlobal: ProbeCapacity | null;
  requiredByTenant: Readonly<Record<string, ProbeCapacity>>;
}

const RECOVERY_LOOKUP_BUDGET_MS = 1_000;

function id(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && !/[\u0000-\u001f\u007f]/.test(value);
}

function ms(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function positive(value: unknown): value is number {
  return ms(value) && value > 0;
}

function capacity(value: unknown): value is ProbeCapacity {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const c = value as Record<string, unknown>;
  return ms(c.startsPerSecond) && ms(c.concurrent) && ms(c.burstStarts);
}

function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : null;
}

function blocked(reason: DiscoveryBlock): DiscoveryPlan {
  return { status: "blocked", reasons: [reason], probes: [], nextCursor: null,
    requiredGlobal: null, requiredByTenant: {} };
}

function rotate(names: readonly string[], after: string | null): string[] {
  // The cursor may disappear from this due set. Continue at its lexical
  // successor, rather than restarting at the first name on every such turn.
  const i = after === null ? 0 : names.findIndex((name) => name > after);
  const start = i < 0 ? 0 : i;
  return [...names.slice(start), ...names.slice(0, start)];
}

function requirement(count: number, envelope: DiscoveryEnvelope): ProbeCapacity | null {
  const startsPerSecond = Math.ceil(count * 1_000 / envelope.periodMs * envelope.maxAttemptsPerLookup);
  const averageConcurrent = Math.ceil(count * envelope.maxLookupMs / envelope.periodMs * envelope.maxAttemptsPerLookup);
  // Any unresolved keys can align at the next deadline. Reserving only for
  // the currently due set would falsely admit a burst just before it is due.
  const burstStarts = count * envelope.maxAttemptsPerLookup;
  const concurrent = Math.max(averageConcurrent, burstStarts);
  return Number.isSafeInteger(startsPerSecond) && Number.isSafeInteger(concurrent) &&
    Number.isSafeInteger(burstStarts)
    ? { startsPerSecond, concurrent, burstStarts } : null;
}

function fairOrder(due: readonly DiscoveryProbe[], cursor: DiscoveryCursor): DiscoveryProbe[] {
  const byTenant = new Map<string, Map<string, DiscoveryProbe[]>>();
  for (const probe of due) {
    let origins = byTenant.get(probe.tenantId);
    if (!origins) { origins = new Map(); byTenant.set(probe.tenantId, origins); }
    let queue = origins.get(probe.originId);
    if (!queue) { queue = []; origins.set(probe.originId, queue); }
    queue.push(probe);
  }

  const tenantQueues = new Map<string, DiscoveryProbe[]>();
  for (const [tenant, origins] of byTenant) {
    const after = Object.hasOwn(cursor.originAfterByTenant, tenant)
      ? cursor.originAfterByTenant[tenant]! : null;
    const originNames = rotate([...origins.keys()].sort(), after);
    for (const queue of origins.values())
      queue.sort((a, b) => a.dueAtMs - b.dueAtMs ||
        (a.objectKey < b.objectKey ? -1 : a.objectKey > b.objectKey ? 1 : 0));
    const ordered: DiscoveryProbe[] = [];
    let pending = true;
    while (pending) {
      pending = false;
      for (const origin of originNames) {
        const item = origins.get(origin)!.shift();
        if (item) { ordered.push(item); pending = true; }
      }
    }
    tenantQueues.set(tenant, ordered);
  }

  const tenantNames = rotate([...tenantQueues.keys()].sort(), cursor.tenantAfter);
  const ordered: DiscoveryProbe[] = [];
  let pending = true;
  while (pending) {
    pending = false;
    for (const tenant of tenantNames) {
      const item = tenantQueues.get(tenant)!.shift();
      if (item) { ordered.push(item); pending = true; }
    }
  }
  return ordered;
}

export function planBoundedDiscovery(
  keys: readonly DiscoveryKey[], nowMs: number, envelope: DiscoveryEnvelope,
  cursor: DiscoveryCursor,
): DiscoveryPlan {
  if (!Array.isArray(keys) || !ms(nowMs) || !record(envelope) || !record(cursor) ||
      !positive(envelope.periodMs) || !positive(envelope.maxLookupMs) ||
      !ms(envelope.maxInterruptionMs) || !ms(envelope.maxPutResponseDelayMs) ||
      !positive(envelope.maxAttemptsPerLookup) || !capacity(envelope.global) ||
      !record(envelope.tenants) || !positive(envelope.maxDispatch) ||
      !(cursor.tenantAfter === null || id(cursor.tenantAfter)) ||
      !record(cursor.originAfterByTenant) ||
      Object.values(cursor.originAfterByTenant).some((value) => !id(value)))
    return blocked("invalid_input");

  const reasons = new Set<DiscoveryBlock>();
  if (envelope.periodMs + envelope.maxLookupMs + envelope.maxInterruptionMs +
      envelope.maxPutResponseDelayMs > RECOVERY_LOOKUP_BUDGET_MS)
    reasons.add("timing_envelope");
  // This planner records one last start per key. It cannot prove a cadence
  // when a prior lookup may still be running at the next scheduled start.
  // A future planner with durable overlapping-attempt records may relax this.
  if (envelope.maxLookupMs >= envelope.periodMs)
    reasons.add("timing_envelope");

  const seen = new Set<string>();
  const counts = new Map<string, number>();
  const due: DiscoveryProbe[] = [];
  for (const key of keys) {
    if (!record(key) || !id(key.tenantId) || !id(key.originId) ||
        !id(key.objectKey) || !Array.isArray(key.grantIds) ||
        key.grantIds.length === 0 || key.grantIds.some((grant) => !id(grant)) ||
        new Set(key.grantIds).size !== key.grantIds.length ||
        !ms(key.issuedAtMs) || key.issuedAtMs > nowMs ||
        !(key.lastProbeStartedAtMs === null ||
          ms(key.lastProbeStartedAtMs) && key.lastProbeStartedAtMs >= key.issuedAtMs &&
          key.lastProbeStartedAtMs <= nowMs) ||
        !["absent", "uncertain", "none"].includes(key.lastProbeOutcome) ||
        (key.lastProbeStartedAtMs === null) !== (key.lastProbeOutcome === "none"))
      return blocked("invalid_input");
    const identity = key.objectKey;
    if (seen.has(identity)) return blocked("duplicate_key");
    seen.add(identity);
    counts.set(key.tenantId, (counts.get(key.tenantId) ?? 0) + 1);

    const dueAtMs = key.lastProbeStartedAtMs === null
      ? key.issuedAtMs + envelope.periodMs
      : key.lastProbeStartedAtMs + envelope.periodMs;
    if (!Number.isSafeInteger(dueAtMs)) return blocked("invalid_input");
    if (key.lastProbeOutcome === "uncertain") reasons.add("uncertain_probe");
    if (nowMs > dueAtMs + envelope.maxInterruptionMs) reasons.add("coverage_gap");
    if (dueAtMs <= nowMs || key.lastProbeOutcome === "uncertain") {
      due.push({ tenantId: key.tenantId, originId: key.originId,
        objectKey: key.objectKey, grantIds: key.grantIds, dueAtMs });
    }
  }

  const requiredByTenant: Record<string, ProbeCapacity> = Object.create(null);
  for (const [tenant, count] of counts) {
    const required = requirement(count, envelope);
    const available = Object.hasOwn(envelope.tenants, tenant)
      ? envelope.tenants[tenant] : undefined;
    if (!required || !capacity(available) ||
        available.startsPerSecond < required.startsPerSecond ||
        available.concurrent < required.concurrent ||
        available.burstStarts < required.burstStarts)
      reasons.add("capacity");
    if (required) requiredByTenant[tenant] = required;
  }
  const requiredGlobal = requirement(keys.length, envelope);
  if (!requiredGlobal || envelope.global.startsPerSecond < requiredGlobal.startsPerSecond ||
      envelope.global.concurrent < requiredGlobal.concurrent ||
      envelope.global.burstStarts < requiredGlobal.burstStarts)
    reasons.add("capacity");
  // A future simultaneous burst must fit a single dispatch as well.
  if (keys.length > envelope.maxDispatch) reasons.add("dispatch_backlog");

  const ordered = fairOrder(due, cursor);
  const probes = ordered.slice(0, envelope.maxDispatch);
  const originAfterByTenant: Record<string, string> = Object.create(null);
  for (const [tenant, origin] of Object.entries(cursor.originAfterByTenant))
    originAfterByTenant[tenant] = origin;
  for (const probe of probes) originAfterByTenant[probe.tenantId] = probe.originId;
  const nextCursor: DiscoveryCursor = { tenantAfter: probes.at(-1)?.tenantId ?? cursor.tenantAfter,
    originAfterByTenant };
  return { status: reasons.size ? "blocked" : "ready", reasons: [...reasons].sort(),
    probes, nextCursor, requiredGlobal, requiredByTenant };
}
