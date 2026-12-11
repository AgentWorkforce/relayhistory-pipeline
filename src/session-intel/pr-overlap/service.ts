/**
 * SERVICE=overlap-alerts (docker/entrypoint.sh): the overlap alerts' GitHub poll as a long-running worker, for an
 * environment with no session-pipeline Lambda (EKS workers). DEFAULT OFF. Each tick runs exactly what the Lambda's
 * `{"overlapAlerts": true}` schedule runs: config.ts overlapAlertsFromEnv(...).forTick(counts).poll().
 *
 * A Deployment with one replica, not a CronJob: github.ts keeps its history and file lists in memory between polls
 * (hourly history, files only when a pull request changes), so a fresh process every minute would re-read every
 * open pull request's files each time and exhaust the installation's rate limit. Two replicas are still safe: the
 * create-only records and leases (alert.ts) let only one judge a pair and only one send a warning.
 *
 *   OVERLAP_ALERTS_ENABLED            exactly "true" runs; unset, "" or "false" is dormant (reads only
 *                                     WORKER_HEALTH_PORT; probes 200 enabled:false; SIGTERM exits 0); anything
 *                                     else refuses startup (exit 2)
 *   OVERLAP_ALERTS_TICK_MS            wait between ticks, 30000..600000, default 60000
 *   OVERLAP_ALERTS_S3_BUCKET          the pipeline (canonical) bucket; records go under overlap-alerts/v1/ at its root
 *   OVERLAP_ALERTS_S3_REGION          that bucket's region (the signing region), required
 *   AWS_CONTAINER_CREDENTIALS_FULL_URI  EKS Pod Identity (the only credential source here)
 *   OVERLAP_ALERTS_OPENAI_API_KEY[_FILE]  the judge's model key (a mounted Secret file is the intended source)
 *   OVERLAP_ALERTS_*                  everything config.ts reads (workspaces, repos, recipient, Relaycast, GitHub)
 *   WORKER_HEALTH_PORT                probe port, default 8081
 *
 * Storage: the role needs s3:ListBucket on the bucket as well as Get/Put under overlap-alerts/v1/. Without it S3 answers
 * 403, not 404, for a record that does not exist yet, and every new alert would stop before judging. Startup reads one
 * absent record key: "unauthorized" refuses (exit 2, s3_missing_key_denied); real denials later still fail closed
 * (claim.ts maps only not_found to "absent").
 *
 * Probes (session-analysis/runner.ts runnerLiveness/runnerReadiness): a tick is good when the poll read at least one
 * repository and nothing failed; it fails when any repository read, judge call, delivery or the deadline failed
 * (tickHealth). A throttled skip is neither. GET /healthz 503 tick_failing after 5 failed ticks in a row, or
 * loop_stalled when no tick ended within tickMs + one tick budget + 60 s; GET /readyz 200 after the first good tick.
 * The next good tick clears a failing streak. Logs: codes and counts only.
 */
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { createS3Store, isObjectStoreError, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import { cachedProvider } from "../../../packages/object-store/src/core.ts";
import { createAnalysisTransport } from "../../session-brief/engine/transport.ts";
import { modelKey } from "../../session-brief/config.ts";
import { envSecret } from "../../shared/azure-blob-settings.ts";
import { podIdentityCredentials, trustedCredentialsUri } from "../../shared/locker.ts";
import { errorFields, log } from "../../shared/log.ts";
import { healthPort, runnerHealthServer, type RunnerHealthState } from "../../session-analysis/runner.ts";
import { objectStoreRecords } from "./claim.ts";
import { OverlapAlertsConfigError, overlapAlertsFromEnv, type OverlapAlerts } from "./config.ts";
import { TICK_BUDGET_MS } from "./hook.ts";

const STAGE = "overlap-alerts";
export const SERVICE_ENABLE_FLAG = "OVERLAP_ALERTS_ENABLED";
const STALL_MARGIN_MS = 60_000;

export class OverlapServiceRefused extends Error {
  readonly code: string;
  constructor(code: string) { super(code); this.name = "OverlapServiceRefused"; this.code = code; }
}
const refuse = (code: string): never => { throw new OverlapServiceRefused(code); };

export function overlapServiceEnabled(env: NodeJS.ProcessEnv): boolean {
  const raw = env[SERVICE_ENABLE_FLAG];
  if (raw === undefined || raw === "" || raw === "false") return false;
  if (raw === "true") return true;
  return refuse("flag_invalid");
}

export interface OverlapServiceConfig { tickMs: number; bucket: string; region: string }

export function overlapServiceConfig(env: NodeJS.ProcessEnv): OverlapServiceConfig {
  const rawTick = env.OVERLAP_ALERTS_TICK_MS?.trim();
  let tickMs = 60_000;
  if (rawTick) {
    if (!/^[1-9]\d{0,8}$/.test(rawTick)) refuse("tick_ms_invalid");
    tickMs = Number(rawTick);
    if (tickMs < 30_000 || tickMs > 600_000) refuse("tick_ms_invalid");
  }
  const bucket = env.OVERLAP_ALERTS_S3_BUCKET?.trim() || refuse("s3_bucket_missing");
  if (!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(bucket)) refuse("s3_bucket_invalid");
  const region = env.OVERLAP_ALERTS_S3_REGION?.trim() || refuse("s3_region_missing");
  if (!/^[a-z]{2}(-[a-z]+)+-\d$/.test(region)) refuse("s3_region_invalid");
  return { tickMs, bucket, region };
}

/** Counts that mean the poll or one of its dependencies failed this tick. A Relaycast 429 (rate-limited) is a throttle. */
export const FAILURE_COUNTS = ["overlap_poll_failed", "overlap_out-of-time", "overlap_failed", "overlap_judge-failed", "overlap_notify-failed"] as const;

export function tickHealth(counts: Record<string, number>): "good" | "failed" | "skipped" {
  if (FAILURE_COUNTS.some((k) => (counts[k] ?? 0) > 0)) return "failed";
  if ((counts.overlap_poll_read ?? 0) > 0) return "good";
  return "skipped";
}

export interface OverlapServicePorts {
  store?: (config: Parameters<typeof createS3Store>[0]) => ObjectStore;
  fetch?: typeof globalThis.fetch;
}

/** The configured poll: refuses (exit 2) on any bad or missing setting rather than run half configured. */
export function overlapServiceAlerts(env: NodeJS.ProcessEnv, cfg: OverlapServiceConfig, ports: OverlapServicePorts = {}): { alerts: OverlapAlerts; store: ObjectStore } {
  const uri = env.AWS_CONTAINER_CREDENTIALS_FULL_URI;
  if (!uri) refuse("credentials_missing");
  if (!trustedCredentialsUri(uri!)) refuse("credentials_endpoint_untrusted");
  const fetcher = ports.fetch ?? globalThis.fetch;
  const credentials = cachedProvider(() => podIdentityCredentials(env, fetcher));
  const store = (ports.store ?? createS3Store)({ bucket: cfg.bucket, region: cfg.region, credentials }) as unknown as ObjectStore;
  const key = modelKey({ OPENAI_API_KEY: envSecret(env, "OVERLAP_ALERTS_OPENAI_API_KEY", "openai_api_key", refuse) });
  if (!key) refuse("openai_api_key_missing");
  let alerts: OverlapAlerts | null;
  try {
    alerts = overlapAlertsFromEnv(env, { store, transport: createAnalysisTransport({ apiKey: () => key! }), ...(ports.fetch ? { fetch: ports.fetch } : {}) });
  } catch (e) {
    if (e instanceof OverlapAlertsConfigError) return refuse(e.code);
    throw e;
  }
  return { alerts: alerts ?? refuse("overlap_alerts_workspaces_missing"), store };
}

/**
 * Startup check that an absent record reads as absent: "unauthorized" (S3 403 without s3:ListBucket) refuses. Any other
 * error (transient) is left to the loop, whose failing ticks the probes report.
 */
export async function assertMissingKeyReadable(store: ObjectStore): Promise<void> {
  try { await objectStoreRecords(store).read(`startup-probe/${randomUUID()}`); }
  catch (error) { if (isObjectStoreError(error, "unauthorized")) refuse("s3_missing_key_denied"); }
}

/** One tick: the poll never throws (hook.ts); every outcome is a count. */
export async function overlapServiceTick(alerts: OverlapAlerts): Promise<Record<string, number>> {
  const counts: Record<string, number> = {};
  await alerts.forTick(counts).poll();
  return counts;
}

export interface OverlapServiceOptions {
  signal?: AbortSignal;
  ports?: OverlapServicePorts;
  onListening?: (port: number) => void;
  host?: string;
  port?: number;
  now?: () => number;
  /** Test ports: replace the wait between ticks and the tick itself. */
  sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
  tick?: () => Promise<Record<string, number>>;
}

/** Resolves when stopped; rejects with OverlapServiceRefused (exit 2) on a refused configuration. */
export async function overlapAlertsService(env: NodeJS.ProcessEnv = process.env, options: OverlapServiceOptions = {}): Promise<{ enabled: boolean; ticks: number }> {
  const now = options.now ?? Date.now;
  const port = options.port ?? healthPort(env);
  const enabled = overlapServiceEnabled(env);
  const cfg = enabled ? overlapServiceConfig(env) : null;
  const built = cfg ? overlapServiceAlerts(env, cfg, options.ports) : null;
  if (built) await assertMissingKeyReadable(built.store);
  const alerts = built?.alerts ?? null;
  const state: RunnerHealthState = { enabled, lastProgressAt: now(), ticks: 0, consecutiveFailures: 0 };
  const maxAgeMs = (cfg?.tickMs ?? 60_000) + TICK_BUDGET_MS + STALL_MARGIN_MS;
  const server = runnerHealthServer(state, maxAgeMs, now);
  const stop = new AbortController();
  options.signal?.addEventListener("abort", () => stop.abort(), { once: true });
  const onSignal = () => stop.abort();
  process.once("SIGTERM", onSignal);
  process.once("SIGINT", onSignal);
  await new Promise<void>((resolve) => server.listen(port, options.host ?? "0.0.0.0", () => resolve()));
  const address = server.address();
  options.onListening?.(typeof address === "object" && address ? address.port : port);
  log.info("overlap alerts service started", { stage: STAGE, state: enabled ? "enabled" : "dormant" });
  try {
    if (!alerts || !cfg) {
      if (!stop.signal.aborted) await new Promise<void>((resolve) => stop.signal.addEventListener("abort", () => resolve(), { once: true }));
      return { enabled, ticks: 0 };
    }
    while (!stop.signal.aborted) {
      const started = now();
      try {
        const counts = await (options.tick ?? (() => overlapServiceTick(alerts)))();
        const health = tickHealth(counts);
        if (health === "good") { state.ticks += 1; state.consecutiveFailures = 0; }
        else if (health === "failed") state.consecutiveFailures += 1;
        const fields = { stage: STAGE, state: health, count: counts.overlap_poll_read ?? 0, failed: FAILURE_COUNTS.reduce((n, k) => n + (counts[k] ?? 0), 0), duration_ms: now() - started };
        if (health === "failed") log.warn("overlap alerts tick failed", fields); else log.info("overlap alerts tick", fields);
      } catch (error) {
        state.consecutiveFailures += 1;
        log.error("overlap alerts tick failed", { stage: STAGE, ...errorFields(error), count: state.consecutiveFailures, duration_ms: now() - started });
      }
      state.lastProgressAt = now();
      if (stop.signal.aborted) break;
      if (options.sleep) await options.sleep(cfg.tickMs, stop.signal);
      else try { await delay(cfg.tickMs, undefined, { signal: stop.signal }); } catch (error) { if (!stop.signal.aborted) throw error; }
    }
    return { enabled, ticks: state.ticks };
  } finally {
    process.off("SIGTERM", onSignal);
    process.off("SIGINT", onSignal);
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

if (import.meta.main)
  overlapAlertsService()
    .then(() => process.exit(0))
    .catch((error) => {
      log.error("overlap alerts service refused", { stage: STAGE, reason: error instanceof OverlapServiceRefused ? error.code : "overlap_alerts_service_failed" });
      process.exit(error instanceof OverlapServiceRefused ? 2 : 1);
    });
