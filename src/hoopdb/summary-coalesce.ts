/**
 * SUMMARY_ENQUEUE_COALESCE (default off): the session index's fan-out keeps at most one pending,
 * never-delivered summary-short / summary-long job per session and machine instead of one per
 * revision (packages/pipeline/src/lib/pipeline/queue.ts coalesceSql). Only the publication-authority
 * path coalesces, because only it enqueues inside one transaction (the per-key lock lives until
 * COMMIT); every production producer (consumer-service, the session-pipeline Lambda, the HoopDb
 * indexer) passes `publication`.
 *
 * Read on the ingest path, so a bad value never stops ingest: `on` turns it on; unset, empty or
 * `off` leaves it off; anything else leaves it off and logs once. A role without exactly what the
 * coalescing statement executes with (USAGE on the schema and table-level SELECT, INSERT and DELETE on
 * sessions.pipeline_jobs; search_consumer_runtime is INSERT-only) keeps the plain INSERT and logs once:
 * the statement would otherwise fail every publication with 42501.
 */
import { log } from "../shared/log.ts";
import { COALESCE_PRIVILEGE_SQL, postgresCoalescePrivileged, type SqlExecutor } from "@rhc/lib/pipeline/queue.ts";

export const SUMMARY_ENQUEUE_COALESCE_VAR = "SUMMARY_ENQUEUE_COALESCE";

let warnedValue = false;
export function summaryEnqueueCoalesceFromEnv(env: NodeJS.ProcessEnv = process.env): boolean {
  const raw = (env[SUMMARY_ENQUEUE_COALESCE_VAR] ?? "").trim().toLowerCase();
  if (raw === "on") return true;
  if (raw !== "" && raw !== "off" && !warnedValue) {
    warnedValue = true;
    log.warn("summary enqueue coalesce off", { stage: "session-indexed", reason: "invalid_value" });
  }
  return false;
}

/** The probe of exactly what the coalescing statement executes with (queue.ts COALESCE_PRIVILEGE_SQL). */
export { COALESCE_PRIVILEGE_SQL };

type Probe = Pick<SqlExecutor, "query">;
const verdicts = new WeakMap<object, Promise<boolean>>();

/**
 * Whether this role may coalesce, probed once per database handle (the role is fixed per handle).
 * A probe that fails is not cached: this enqueue takes the plain INSERT and the next one probes again.
 */
export async function coalescePrivileged(owner: object, db: Probe): Promise<boolean> {
  const known = verdicts.get(owner);
  if (known) return known;
  const probe = postgresCoalescePrivileged(db).then(
    (ok) => {
      if (!ok) log.warn("summary enqueue coalesce off", { stage: "session-indexed", reason: "queue_privilege_missing" });
      else log.info("summary enqueue coalesce on", { stage: "session-indexed", state: "on" });
      return ok;
    },
    () => {
      verdicts.delete(owner);
      log.warn("summary enqueue coalesce skipped", { stage: "session-indexed", reason: "privilege_probe_failed" });
      return false;
    },
  );
  verdicts.set(owner, probe);
  return probe;
}
