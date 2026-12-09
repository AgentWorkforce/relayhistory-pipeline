/** SUMMARY_FRESH_FIRST_HOURS / SUMMARY_MAX_AGE_DAYS: the strict env parse and the startup index probe (PGlite, synthetic only). */
import { afterAll, describe, expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  SUMMARY_CLAIM_INDEX_NAME,
  SUMMARY_CLAIM_INDEX_SQL,
  probeSummaryClaimIndex,
  summaryClaimOptions,
  summaryClaimSettingsFromEnv,
  summaryClaimStartup,
  SUMMARY_FRESH_FIRST_HOURS_VAR,
  SUMMARY_MAX_AGE_DAYS_VAR,
  summaryFreshFirstHoursFromEnv,
  summaryMaxAgeDaysFromEnv,
} from "../summary-claim.ts";
import { SUMMARY_CLAIM_STAGES } from "../vendor.ts";
import { captureLogs } from "./golden.ts";

const root = join(import.meta.dir, "../../..");
const SUMMARY = ["summary-short", "summary-long"] as const;
const OTHER = ["object-landed", "session-indexed", "backfill-activation"] as const;

const settings = [
  { name: SUMMARY_FRESH_FIRST_HOURS_VAR, parse: summaryFreshFirstHoursFromEnv, max: 168, good: [["1", 1], ["24", 24], ["168", 168]] },
  { name: SUMMARY_MAX_AGE_DAYS_VAR, parse: summaryMaxAgeDaysFromEnv, max: 365, good: [["1", 1], ["7", 7], ["365", 365]] },
] as const;

for (const s of settings) {
  describe(`${s.name} parse`, () => {
    test("unset or empty is off", () => {
      expect(s.parse({})).toBeUndefined();
      expect(s.parse({ [s.name]: "" })).toBeUndefined();
    });

    test.each(s.good.map(([raw, n]) => [raw, n] as const))("%p is %p", (raw, n) => {
      expect(s.parse({ [s.name]: raw })).toBe(n);
    });

    test.each(["0", String(s.max + 1), "999", "1000", "07", "+7", "-1", "1.5", "7d", " 7", "7 ", "7\n", "1e1", "0x7", "off", "on", "true", " "])(
      "%p refuses startup without echoing the value",
      (raw) => {
        let message = "";
        try {
          s.parse({ [s.name]: raw });
        } catch (e) {
          message = (e as Error).message;
        }
        expect(message).toBe(`96bulls: ${s.name} must be an integer from 1 to ${s.max} (plain decimal digits) when set`);
      },
    );
  });
}

describe("summary claim settings", () => {
  test("apply to the two summary stages only", () => {
    expect([...SUMMARY_CLAIM_STAGES]).toEqual([...SUMMARY]);
    const both = { [SUMMARY_FRESH_FIRST_HOURS_VAR]: "6", [SUMMARY_MAX_AGE_DAYS_VAR]: "7" };
    expect(summaryClaimSettingsFromEnv([...SUMMARY], both)).toEqual({ freshFirstHours: 6, maxAgeDays: 7 });
    expect(summaryClaimSettingsFromEnv(["summary-long"], { [SUMMARY_MAX_AGE_DAYS_VAR]: "7" })).toEqual({ maxAgeDays: 7 });
    expect(summaryClaimSettingsFromEnv([...SUMMARY], {})).toEqual({});
    // A worker without a summary stage never reads them, so not even a malformed value matters there.
    expect(summaryClaimSettingsFromEnv([...OTHER], { [SUMMARY_FRESH_FIRST_HOURS_VAR]: "x", [SUMMARY_MAX_AGE_DAYS_VAR]: "x" })).toEqual({});
    expect(() => summaryClaimSettingsFromEnv([...SUMMARY], { [SUMMARY_MAX_AGE_DAYS_VAR]: "x" })).toThrow(SUMMARY_MAX_AGE_DAYS_VAR);
    expect(summaryClaimOptions("summary-short", { freshFirstHours: 6, maxAgeDays: 7 })).toEqual({ freshFirstHours: 6, maxAgeDays: 7 });
    for (const stage of [...OTHER, "status-classify"] as const) expect(summaryClaimOptions(stage, { freshFirstHours: 6, maxAgeDays: 7 })).toEqual({});
  });
});

describe("summary claim startup index probe (pglite)", () => {
  const pg = new PGlite();
  afterAll(() => pg.close());
  let queries = 0;
  const db = { query: async <R,>(text: string, params?: unknown[]) => { queries++; return { rows: (await pg.query<R>(text, params)).rows }; } };
  const pending = () => readFileSync(join(root, "supabase/pending/pipeline_jobs_fresh_first.sql"), "utf8");

  test("both off: no query, no line", async () => {
    const { lines } = await captureLogs(() => summaryClaimStartup(db, {}));
    expect(queries).toBe(0);
    expect(lines.filter((l) => (l as { message?: string }).message === "summary claim")).toEqual([]);
  });

  test("absent refuses (index_missing) for either setting; built and valid passes and logs; invalid refuses (index_invalid)", async () => {
    // The base table's shape (20261025000600_pipeline_queue.sql), enough for the operator index.
    await pg.exec(`CREATE SCHEMA sessions;
      CREATE TABLE sessions.pipeline_jobs (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, stage text NOT NULL,
        visible_at timestamptz NOT NULL DEFAULT now(), enqueued_at timestamptz NOT NULL DEFAULT now())`);
    await expect(summaryClaimStartup(db, { freshFirstHours: 24 })).rejects.toThrow(
      `SUMMARY_FRESH_FIRST_HOURS needs a valid sessions.${SUMMARY_CLAIM_INDEX_NAME} (index_missing; see supabase/pending/pipeline_jobs_fresh_first.sql)`,
    );
    await expect(summaryClaimStartup(db, { maxAgeDays: 7 })).rejects.toThrow(`SUMMARY_MAX_AGE_DAYS needs a valid sessions.${SUMMARY_CLAIM_INDEX_NAME} (index_missing`);
    await expect(summaryClaimStartup(db, { freshFirstHours: 24, maxAgeDays: 7 })).rejects.toThrow("SUMMARY_FRESH_FIRST_HOURS and SUMMARY_MAX_AGE_DAYS need a valid");
    // An index of another name on the table does not count.
    await pg.exec("CREATE INDEX pipeline_jobs_other_idx ON sessions.pipeline_jobs (stage, enqueued_at, id)");
    await expect(summaryClaimStartup(db, { maxAgeDays: 7 })).rejects.toThrow("index_missing");
    await pg.exec(pending());
    // Idempotent once built.
    await pg.exec(pending());
    const { lines } = await captureLogs(() => summaryClaimStartup(db, { freshFirstHours: 6, maxAgeDays: 7 }));
    expect(lines.filter((l) => (l as { message?: string }).message === "summary claim")).toMatchObject([
      { stage: "summary", state: "policy_on", fresh_first_hours: 6, max_age_days: 7 },
    ]);
    // A failed or unfinished CONCURRENTLY build leaves the index present but not valid.
    await pg.query(`UPDATE pg_catalog.pg_index SET indisvalid=false WHERE indexrelid='sessions.${SUMMARY_CLAIM_INDEX_NAME}'::regclass`);
    await expect(summaryClaimStartup(db, { freshFirstHours: 24 })).rejects.toThrow("index_invalid");
    await pg.query(`UPDATE pg_catalog.pg_index SET indisvalid=true, indisready=false WHERE indexrelid='sessions.${SUMMARY_CLAIM_INDEX_NAME}'::regclass`);
    await expect(summaryClaimStartup(db, { maxAgeDays: 7 })).rejects.toThrow("index_invalid");
  });

  // Negative controls: each builds a same-name index that IF NOT EXISTS would keep, and each must refuse.
  const IDX = `sessions.${SUMMARY_CLAIM_INDEX_NAME}`;
  const PRED = "WHERE stage IN ('summary-short', 'summary-long')";
  const wrong: [string, string, string][] = [
    ["wrong key order", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (enqueued_at, stage, id) ${PRED}`, "index_mismatch"],
    ["missing key column", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage, enqueued_at) ${PRED}`, "index_mismatch"],
    ["an extra key column", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage, enqueued_at, id, visible_at) ${PRED}`, "index_mismatch"],
    ["an INCLUDE column", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage, enqueued_at, id) INCLUDE (visible_at) ${PRED}`, "index_mismatch"],
    ["no predicate", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage, enqueued_at, id)`, "index_mismatch"],
    ["a different predicate", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage, enqueued_at, id) WHERE stage IN ('summary-long')`, "index_mismatch"],
    ["a wider predicate", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage, enqueued_at, id) WHERE stage IN ('summary-short', 'summary-long', 'status-classify')`, "index_mismatch"],
    ["a descending key", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage, enqueued_at DESC, id) ${PRED}`, "index_mismatch"],
    ["unique", `CREATE UNIQUE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage, enqueued_at, id) ${PRED}`, "index_mismatch"],
    ["an expression key", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (lower(stage), enqueued_at, id) ${PRED}`, "index_mismatch"],
    ["a non-default operator class", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage text_pattern_ops, enqueued_at, id) ${PRED}`, "index_mismatch"],
    ["another collation", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs (stage COLLATE "C", enqueued_at, id) ${PRED}`, "index_mismatch"],
    ["hash, not btree", `CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.pipeline_jobs USING hash (stage) ${PRED}`, "index_mismatch"],
    ["the same name on another table", `CREATE TABLE sessions.other_jobs (id bigint, stage text, enqueued_at timestamptz);
      CREATE INDEX ${SUMMARY_CLAIM_INDEX_NAME} ON sessions.other_jobs (stage, enqueued_at, id) ${PRED}`, "index_missing"],
  ];
  test.each(wrong)("refuses a same-name index with %s (and the pending file's IF NOT EXISTS keeps it)", async (_name, ddl, reason) => {
    await pg.exec(`DROP INDEX IF EXISTS ${IDX}; DROP TABLE IF EXISTS sessions.other_jobs`);
    await pg.exec(ddl);
    // The operator file would skip it: the name is taken.
    await pg.exec(pending());
    expect(await probeSummaryClaimIndex(db)).toBe(reason.replace("index_", ""));
    await expect(summaryClaimStartup(db, { freshFirstHours: 24 })).rejects.toThrow(reason);
    await expect(summaryClaimStartup(db, { maxAgeDays: 7 })).rejects.toThrow(reason);
  });

  test("a failed CONCURRENTLY build of the right definition is index_invalid; dropped and rebuilt from the file, it passes", async () => {
    await pg.exec(`DROP INDEX IF EXISTS ${IDX}; DROP TABLE IF EXISTS sessions.other_jobs`);
    await pg.exec(pending());
    await pg.query(`UPDATE pg_catalog.pg_index SET indisvalid=false WHERE indexrelid='${IDX}'::regclass`);
    expect(await probeSummaryClaimIndex(db)).toBe("invalid");
    await pg.exec(`DROP INDEX ${IDX}`);
    await pg.exec(pending());
    expect(await probeSummaryClaimIndex(db)).toBe("valid");
  });

  test("the pending file's check is the startup probe, word for word", () => {
    const text = pending();
    const block = text.slice(text.indexOf("-- check-begin\n") + "-- check-begin\n".length, text.indexOf("-- check-end"));
    const fromFile = block.split("\n").map((l) => l.replace(/^--/, "")).join("\n").replace(/;\s*$/, "");
    const squash = (s: string) => s.replace(/\s+/g, " ").trim();
    expect(squash(fromFile)).toBe(squash(SUMMARY_CLAIM_INDEX_SQL));
  });

  test("a probe error refuses startup (index_unverified)", async () => {
    const failing = { query: async () => { throw new Error("synthetic probe failure"); } };
    await expect(summaryClaimStartup(failing as never, { maxAgeDays: 7 })).rejects.toThrow("index_unverified");
  });
});
