/**
 * The summary claim settings (summary-short, summary-long only: SUMMARY_CLAIM_STAGES in
 * packages/pipeline/src/lib/pipeline/queue.ts). Both unset or empty: every claim is today's FIFO claim,
 * byte for byte. A worker without a summary stage never reads them.
 *
 * SUMMARY_FRESH_FIRST_HOURS: an integer from 1 to 168 (plain decimal digits). Each summary claim first
 * takes jobs enqueued in the last that many hours (oldest of them first), then fills the batch FIFO, in one
 * statement under one lease. It reorders work and adds no capacity: while jobs arrive faster than the workers
 * finish them, the backlog older than the window waits for spare capacity.
 *
 * SUMMARY_MAX_AGE_DAYS: an integer from 1 to 365 (plain decimal digits). A summary claim never takes a job
 * enqueued more than that many days ago, and before each claim at most AGE_OUT_BATCH such jobs are set aside
 * into the dead letter store (event error code `aged_out`), from where the existing replay recovers them.
 *
 * Anything else refuses startup. Index: supabase/pending/pipeline_jobs_fresh_first.sql (CREATE INDEX
 * CONCURRENTLY, an operator job). With either setting on, a worker running a summary stage refuses to start
 * unless that index is present and valid, so neither the fresh selection nor the age-out pass scans the
 * whole backlog.
 */
import {
  FRESH_FIRST_HOURS_MAX,
  FRESH_FIRST_HOURS_MIN,
  isSummaryClaimStage,
  MAX_AGE_DAYS_MAX,
  MAX_AGE_DAYS_MIN,
  type QueuedStage,
} from "./vendor.ts";
import type { HoopDb } from "./db.ts";
import { log } from "./log.ts";

export const SUMMARY_FRESH_FIRST_HOURS_VAR = "SUMMARY_FRESH_FIRST_HOURS";
export const SUMMARY_MAX_AGE_DAYS_VAR = "SUMMARY_MAX_AGE_DAYS";

/** Strict: unset or empty is undefined; otherwise only plain decimal digits in range, else it throws (never clamps or echoes). */
function strictInteger(env: NodeJS.ProcessEnv, name: string, min: number, max: number): number | undefined {
  const raw = env[name];
  if (raw === undefined || raw === "") return undefined;
  if (/^[1-9][0-9]{0,2}$/.test(raw)) {
    const n = Number(raw);
    if (n >= min && n <= max) return n;
  }
  throw new Error(`96bulls: ${name} must be an integer from ${min} to ${max} (plain decimal digits) when set`);
}

export function summaryFreshFirstHoursFromEnv(env: NodeJS.ProcessEnv = process.env): number | undefined {
  return strictInteger(env, SUMMARY_FRESH_FIRST_HOURS_VAR, FRESH_FIRST_HOURS_MIN, FRESH_FIRST_HOURS_MAX);
}

export function summaryMaxAgeDaysFromEnv(env: NodeJS.ProcessEnv = process.env): number | undefined {
  return strictInteger(env, SUMMARY_MAX_AGE_DAYS_VAR, MAX_AGE_DAYS_MIN, MAX_AGE_DAYS_MAX);
}

export interface SummaryClaimSettings {
  freshFirstHours?: number;
  maxAgeDays?: number;
}

/**
 * Both settings, read only when `stages` include a summary stage (otherwise `{}` without reading the env).
 * A malformed value throws, so the worker refuses to start.
 */
export function summaryClaimSettingsFromEnv(stages: readonly QueuedStage[], env: NodeJS.ProcessEnv = process.env): SummaryClaimSettings {
  if (!stages.some(isSummaryClaimStage)) return {};
  const freshFirstHours = summaryFreshFirstHoursFromEnv(env);
  const maxAgeDays = summaryMaxAgeDaysFromEnv(env);
  return {
    ...(freshFirstHours === undefined ? {} : { freshFirstHours }),
    ...(maxAgeDays === undefined ? {} : { maxAgeDays }),
  };
}

/** The consumer options for `stage`: the settings for a summary stage, nothing for any other. */
export function summaryClaimOptions(stage: QueuedStage, settings: SummaryClaimSettings): SummaryClaimSettings {
  return isSummaryClaimStage(stage) ? settings : {};
}

/** The operator index both settings need (supabase/pending/pipeline_jobs_fresh_first.sql). */
export const SUMMARY_CLAIM_INDEX_SCHEMA = "sessions";
export const SUMMARY_CLAIM_INDEX_TABLE = "pipeline_jobs";
export const SUMMARY_CLAIM_INDEX_NAME = "pipeline_jobs_fresh_first_idx";

/**
 * The catalog probe: one row per index of that name on that table, `valid` true only when the index is
 * usable (indisvalid, indisready, indislive). Constants only, no parameter.
 */
export const SUMMARY_CLAIM_INDEX_SQL =
  "SELECT (i.indisvalid AND i.indisready AND i.indislive) AS valid " +
  "FROM pg_catalog.pg_index i " +
  "JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid " +
  "JOIN pg_catalog.pg_class t ON t.oid = i.indrelid " +
  "JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace " +
  `WHERE n.nspname = '${SUMMARY_CLAIM_INDEX_SCHEMA}' AND t.relname = '${SUMMARY_CLAIM_INDEX_TABLE}' AND c.relname = '${SUMMARY_CLAIM_INDEX_NAME}'`;

export const SUMMARY_CLAIM_INDEX_REASONS = Object.freeze({
  missing: "index_missing",
  invalid: "index_invalid",
  unverified: "index_unverified",
} as const);

/**
 * The startup check with either setting on: resolves only when the index is present and valid, then logs
 * one line; otherwise throws (fail closed), so the worker refuses to start. A probe error refuses too.
 * Nothing to check (both off) resolves without a query.
 */
export async function summaryClaimStartup(db: Pick<HoopDb, "query">, settings: SummaryClaimSettings): Promise<void> {
  const names = [
    ...(settings.freshFirstHours === undefined ? [] : [SUMMARY_FRESH_FIRST_HOURS_VAR]),
    ...(settings.maxAgeDays === undefined ? [] : [SUMMARY_MAX_AGE_DAYS_VAR]),
  ];
  if (!names.length) return;
  let state: "valid" | "invalid" | "missing" | "unverified";
  try {
    const rows = (await db.query<{ valid?: unknown }>(SUMMARY_CLAIM_INDEX_SQL)).rows;
    state = rows.length === 0 ? "missing" : rows.some((r) => r.valid === true) ? "valid" : "invalid";
  } catch {
    state = "unverified";
  }
  if (state !== "valid")
    throw new Error(
      `96bulls: ${names.join(" and ")} need${names.length === 1 ? "s" : ""} a valid ${SUMMARY_CLAIM_INDEX_SCHEMA}.${SUMMARY_CLAIM_INDEX_NAME} ` +
        `(${SUMMARY_CLAIM_INDEX_REASONS[state]}; see supabase/pending/pipeline_jobs_fresh_first.sql)`,
    );
  log.info("summary claim", {
    stage: "summary",
    state: "policy_on",
    ...(settings.freshFirstHours === undefined ? {} : { fresh_first_hours: settings.freshFirstHours }),
    ...(settings.maxAgeDays === undefined ? {} : { max_age_days: settings.maxAgeDays }),
  });
}
