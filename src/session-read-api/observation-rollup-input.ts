import { z } from "zod";
import { ObservationInputError, observationWindow, type ObservationRollupInput } from "./session-observation.ts";

const count = z.number().int().nonnegative().max(50_000);
const dimension = z.string().min(1).max(512).regex(/^[^\u0000-\u001f\u007f]+$/u);
const decimal = z.string().max(128).regex(/^(0|[1-9][0-9]*)$/u);
const requests = z.object({ measured: count, missing: count, unsupported: count, invalid: count, conflicting: count, unidentified: count });
const tokens = z.object({ input: decimal, output: decimal, reasoning: decimal, cacheRead: decimal, cacheCreate: decimal,
  cacheCreate5m: decimal.nullable(), cacheCreate1h: decimal.nullable() });
const cost = z.object({ basis: z.literal("provider_reported"), knownRequests: count,
  knownSubtotalUsdMicros: decimal.nullable(), totalUsdMicros: decimal.nullable() });
const report = z.object({
  schema: z.literal("agent-relay.session-observation.v1"), organizationId: dimension, workspaceId: dimension,
  source: dimension, sessionId: dimension,
  window: z.object({ since: z.string().max(32), until: z.string().max(32) }),
  coverage: z.object({ requests, complete: z.boolean() }),
  days: z.array(z.object({ day: z.string().regex(/^\d{4}-\d{2}-\d{2}$/u), model: dimension.nullable(), provider: dimension.nullable(),
    requests, tokens, cost })).max(2_000),
});

/** Parse external JSON without accepting counters as floats or silently dropping invalid reports. */
export function parseObservationReports(value: unknown): ObservationRollupInput[] {
  const parsed = z.array(report).min(1).max(10_000).safeParse(value);
  if (!parsed.success) throw new ObservationInputError("reports_invalid");
  for (const item of parsed.data) {
    const normalized = observationWindow(item.window.since, item.window.until);
    if (normalized.since !== item.window.since || normalized.until !== item.window.until)
      throw new ObservationInputError("rollup_window_invalid");
    const counts = { measured: 0, missing: 0, unsupported: 0, invalid: 0, conflicting: 0, unidentified: 0 };
    const groups = new Set<string>();
    for (const day of item.days) {
      const date = new Date(`${day.day}T00:00:00Z`);
      if (!Number.isFinite(date.getTime()) || date.toISOString().slice(0, 10) !== day.day)
        throw new ObservationInputError("rollup_day_invalid");
      if (day.day < item.window.since.slice(0, 10) || day.day > item.window.until.slice(0, 10) || (item.window.until.endsWith("T00:00:00.000Z") && day.day === item.window.until.slice(0, 10)))
        throw new ObservationInputError("rollup_day_outside_window");
      const key = JSON.stringify([day.day, day.model, day.provider]);
      if (groups.has(key)) throw new ObservationInputError("rollup_group_duplicate");
      groups.add(key);
      for (const key of Object.keys(counts) as Array<keyof typeof counts>) counts[key] += day.requests[key];
      const total = Object.values(day.requests).reduce((a, b) => a + b, 0);
      if (day.cost.knownRequests > day.requests.measured ||
        (day.cost.totalUsdMicros !== null && (day.cost.knownRequests !== total || day.cost.totalUsdMicros !== day.cost.knownSubtotalUsdMicros)) ||
        ((day.cost.knownRequests === 0) !== (day.cost.knownSubtotalUsdMicros === null)))
        throw new ObservationInputError("rollup_cost_invalid");
    }
    if (Object.keys(counts).some(key => counts[key as keyof typeof counts] !== item.coverage.requests[key as keyof typeof counts]))
      throw new ObservationInputError("rollup_coverage_invalid");
    if (item.coverage.complete && (counts.measured === 0 || Object.entries(counts).some(([key, n]) => key !== "measured" && n !== 0)))
      throw new ObservationInputError("rollup_coverage_invalid");
  }
  return parsed.data;
}
