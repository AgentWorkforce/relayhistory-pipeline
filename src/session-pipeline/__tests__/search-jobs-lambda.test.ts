/**
 * The Lambda's search-job wiring (docs/handoffs/incremental-search-indexing.md §5.1, §8): with every flag off the
 * Lambda is unchanged and sends no search-index SQL; SEARCH_JOBS_ENABLED and SEARCH_WAKE_ENQUEUE parse strictly;
 * on, the batch's follow-on claim and the schedule run the stage-specific loop. Synthetic, secret-free data only.
 */
import { afterEach, describe, expect, test } from "bun:test";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { HoopDb } from "../../shared/db.ts";
import { createPipelineLambdaHandler, drainSearchJobs, invocationDeps, lambdaEnv, runtimeFromSecret, type Runtime } from "../lambda.ts";
import type { SearchIndexDeps } from "../search-index.ts";

const BASE = {
  AWS_REGION: "us-east-1", PIPELINE_RAW_S3_BUCKET: "bucket", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
  SESSION_PIPELINE_SECRET_ARN: "arn", SESSION_PIPELINE_QUEUE_URL: "https://sqs",
};
const SECRET = JSON.stringify({ hoopdb_url: "postgresql://synthetic.invalid/fixture", clickhouse: { url: "https://ch.invalid", user: "u", password: "p", database: "d" } });

/** Every statement any path sends, through the pool and through transactions. */
function recordingDb(opts: {
  catchUpError?: string;
  probeError?: string;
  catchUpSummary?: { visited: number; enqueued: number; skipped: number };
} = {}) {
  const sql: string[] = [];
  const tx: SqlExecutor = { async query<R>(text: string) {
    sql.push(text);
    if (opts.catchUpError && text.includes("work_group_evidence_catch_up_run_v1"))
      throw Object.assign(new Error("catch-up failed"), { code: opts.catchUpError });
    if (opts.probeError && text.includes("claim_search_probe_v1"))
      throw Object.assign(new Error("probe failed"), { code: opts.probeError });
    return { rows: (text.includes("work_group_evidence_catch_up_run_v1")
      ? [opts.catchUpSummary ?? { visited: 2, enqueued: 2, skipped: 0 }] : []) as R[] };
  } };
  const client = {
    query: async (text: string, params?: unknown[]) => tx.query(text, params),
    release: () => {},
  };
  const db = { ...tx, pool: { connect: async () => client }, end: async () => {} } as unknown as HoopDb;
  const transact: SearchIndexDeps["transact"] = (work) => work(tx);
  return { sql, db, transact };
}
const searchSql = (sql: string[]) => sql.filter((s) => /search-index|pipeline_jobs|search_catchup_cursor|search_stage_archive|enqueue_managed_search_wake|claim_search_jobs_v1|claim_search_probe_v1|settle_search_job_v1|search_job_claims/.test(s));
/** The runtime boundary's two RPCs (migration 20261105062300): the only search SQL the Lambda may send. */
const searchRpcs = (sql: string[]) => sql.filter((s) => /claim_search_jobs_v1|claim_search_probe_v1|settle_search_job_v1/.test(s));

const saved = { ...process.env };
afterEach(() => { process.env = { ...saved }; });

describe("flags off: the Lambda is unchanged", () => {
  test("lambdaEnv carries neither search-jobs field, and the runtime's writer passes enqueueSearchWake: false", () => {
    const env = lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1" });
    expect("searchJobs" in env).toBe(false);
    expect("searchWakeEnqueue" in env).toBe(false);
    const rt = runtimeFromSecret(env, SECRET, "synthetic-generation");
    expect(rt.deps.pointer.publication?.enqueueSearchWake).toBe(false);
    expect("searchJobs" in rt.deps).toBe(false);
  });

  test("invocationDeps returns the very same deps; an SQS batch sends no search-index SQL; the schedule loads nothing", async () => {
    const { sql, db, transact } = recordingDb();
    const rt = {
      env: lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1" }),
      deps: { pointer: { db, reader: { provider: "s3" } }, search: { transact } },
    } as unknown as Runtime;
    const context = { getRemainingTimeInMillis: () => 300_000 };
    expect(invocationDeps(rt, context)).toBe(rt.deps);
    let loaded = 0;
    const handler = createPipelineLambdaHandler({ loadRuntime: async () => { loaded++; return rt; } });
    // An S3 test event: processBatch skips it, so any SQL would come from a search-jobs follow-on.
    const body = JSON.stringify({ Event: "s3:TestEvent" });
    expect(await handler({ Records: [{ messageId: "m1", body }] } as never, context as never)).toEqual({ batchItemFailures: [] });
    expect(loaded).toBe(1);
    expect(searchSql(sql)).toEqual([]);
    expect(searchRpcs(sql)).toEqual([]);
    delete process.env.SEARCH_JOBS_ENABLED;
    expect(await handler({ searchJobs: true } as never, context as never)).toEqual({ ok: true });
    expect(loaded).toBe(1);
    // SEARCH_JOBS_ENABLED off: no search RPC at all, neither a claim nor a settlement.
    expect(searchSql(sql)).toEqual([]);
    expect(searchRpcs(sql)).toEqual([]);
    expect(sql.some((s) => /claim_search_jobs_v1|claim_search_probe_v1|settle_search_job_v1/.test(s))).toBe(false);
  });
});

describe("flag parsing", () => {
  test("SEARCH_JOBS_ENABLED is strict, needs the search stage, and bounds SEARCH_JOBS_CLAIM", () => {
    expect(lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1" }).searchJobs).toEqual({ claim: 5 });
    expect(lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_CLAIM: "12" }).searchJobs).toEqual({ claim: 12 });
    expect(lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "0" }).searchJobs).toBeUndefined();
    expect(() => lambdaEnv({ ...BASE, SEARCH_JOBS_ENABLED: "1" })).toThrow("SEARCH_JOBS_ENABLED=1 needs SEARCH_INDEX_ENABLED=1");
    expect(() => lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "true" })).toThrow("SEARCH_JOBS_ENABLED must be 1 or 0");
    for (const claim of ["0", "21", "2.5", "x"])
      expect(() => lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_CLAIM: claim })).toThrow("SEARCH_JOBS_CLAIM");
  });

  test("the evidence catch-up is exact-true, bounded, and requires the normal search-job mode", () => {
    expect(lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: "true" }).searchJobs)
      .toEqual({ claim: 5, evidenceCatchUp: { limit: 100 } });
    expect(lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: "true", SEARCH_JOBS_EVIDENCE_CATCH_UP_LIMIT: "500" }).searchJobs)
      .toEqual({ claim: 5, evidenceCatchUp: { limit: 500 } });
    for (const value of ["1", "TRUE", " true ", "yes"])
      expect(() => lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: value })).toThrow("must be true or false");
    expect(() => lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: "true" })).toThrow("needs SEARCH_JOBS_ENABLED=1");
    for (const limit of ["0", "501", "2.5", "x"])
      expect(() => lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_LIMIT: limit })).toThrow("SEARCH_JOBS_EVIDENCE_CATCH_UP_LIMIT");
  });

  test("SEARCH_WAKE_ENQUEUE=1 turns the writer on; anything but 1/0/unset refuses init", () => {
    const env = lambdaEnv({ ...BASE, SEARCH_WAKE_ENQUEUE: "1" });
    expect(env.searchWakeEnqueue).toBe(true);
    expect(runtimeFromSecret(env, SECRET, "synthetic-generation").deps.pointer.publication?.enqueueSearchWake).toBe(true);
    expect(() => lambdaEnv({ ...BASE, SEARCH_WAKE_ENQUEUE: "yes" })).toThrow("SEARCH_WAKE_ENQUEUE must be 1 or 0");
  });
});

describe("flags on: the stage-specific loop", () => {
  test("the batch's follow-on claims search-index jobs once after the batch; the schedule does the same", async () => {
    process.env.SEARCH_JOBS_ENABLED = "1";
    process.env.SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED = "true";
    const { sql, db, transact } = recordingDb();
    const rt = {
      env: lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_CLAIM: "3", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: "true", SEARCH_JOBS_EVIDENCE_CATCH_UP_LIMIT: "7" }),
      deps: { pointer: { db, reader: { provider: "s3" } }, search: { transact } },
    } as unknown as Runtime;
    const context = { getRemainingTimeInMillis: () => 300_000 };
    const deps = invocationDeps(rt, context);
    expect(typeof deps.searchJobs?.drain).toBe("function");
    const handler = createPipelineLambdaHandler({ loadRuntime: async () => rt });
    const body = JSON.stringify({ Event: "s3:TestEvent" });
    expect(await handler({ Records: [{ messageId: "m1", body }] } as never, context as never)).toEqual({ batchItemFailures: [] });
    const claims = () => searchSql(sql).filter((s) => s.includes("sessions.claim_search_jobs_v1("));
    // The loop's only search SQL is the runtime boundary: no direct pipeline_jobs statement.
    const direct = () => searchSql(sql).filter((s) => !/claim_search_jobs_v1|claim_search_probe_v1|settle_search_job_v1/.test(s));
    expect(claims()).toHaveLength(1);
    expect(await handler({ searchJobs: true } as never, context as never)).toEqual({ ok: true });
    expect(claims()).toHaveLength(2);
    const catchUps = () => sql.filter((s) => s.includes("work_group_evidence_catch_up_run_v1"));
    expect(catchUps()).toHaveLength(1);
    expect(sql.findLastIndex((s) => s.includes("claim_search_jobs_v1("))).toBeLessThan(sql.indexOf(catchUps()[0]!));
    expect(sql.indexOf("SET LOCAL statement_timeout = '15s'")).toBeLessThan(sql.indexOf(catchUps()[0]!));
    // Past the deadline margin nothing is claimed.
    expect(await drainSearchJobs({ sql: db, search: rt.deps.search!, claim: 3, deadline: () => true })).toMatchObject({ claimed: 0 });
    expect(claims()).toHaveLength(2);
    expect(direct()).toEqual([]);
  });

  test("a catch-up timeout rolls back after the ordinary probe and drain have run", async () => {
    process.env.SEARCH_JOBS_ENABLED = "1";
    process.env.SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED = "true";
    const { sql, db, transact } = recordingDb({ catchUpError: "57014" });
    const rt = {
      env: lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: "true" }),
      deps: { pointer: { db, reader: { provider: "s3" } }, search: { transact } },
    } as unknown as Runtime;
    const handler = createPipelineLambdaHandler({ loadRuntime: async () => rt });

    expect(await handler({ searchJobs: true } as never, { getRemainingTimeInMillis: () => 300_000 } as never))
      .toEqual({ ok: false });
    const catchUp = sql.findIndex((s) => s.includes("work_group_evidence_catch_up_run_v1"));
    const probe = sql.findIndex((s) => s.includes("claim_search_probe_v1"));
    const claim = sql.findIndex((s) => s.includes("claim_search_jobs_v1"));
    expect(catchUp).toBeGreaterThan(probe);
    expect(catchUp).toBeGreaterThan(claim);
    expect(sql).toContain("SET LOCAL statement_timeout = '15s'");
    expect(sql).toContain("ROLLBACK");
  });

  test("an idle successful drain may record all-skipped catch-up health", async () => {
    process.env.SEARCH_JOBS_ENABLED = "1";
    process.env.SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED = "true";
    const { sql, db, transact } = recordingDb({
      catchUpSummary: { visited: 2, enqueued: 0, skipped: 2 },
    });
    const rt = {
      env: lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: "true" }),
      deps: { pointer: { db, reader: { provider: "s3" } }, search: { transact } },
    } as unknown as Runtime;
    const handler = createPipelineLambdaHandler({ loadRuntime: async () => rt });

    expect(await handler({ searchJobs: true } as never, { getRemainingTimeInMillis: () => 300_000 } as never))
      .toEqual({ ok: true });
    expect(sql.filter((text) => text.includes("work_group_evidence_catch_up_run_v1"))).toHaveLength(1);
  });

  test("an ordinary probe failure records no catch-up health", async () => {
    process.env.SEARCH_JOBS_ENABLED = "1";
    process.env.SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED = "true";
    const { sql, db, transact } = recordingDb({ probeError: "42501" });
    const rt = {
      env: lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: "true" }),
      deps: { pointer: { db, reader: { provider: "s3" } }, search: { transact } },
    } as unknown as Runtime;
    const handler = createPipelineLambdaHandler({ loadRuntime: async () => rt });

    expect(await handler({ searchJobs: true } as never, { getRemainingTimeInMillis: () => 300_000 } as never))
      .toEqual({ ok: false });
    expect(sql.some((text) => text.includes("claim_search_probe_v1"))).toBe(true);
    expect(sql.some((text) => text.includes("work_group_evidence_catch_up_run_v1"))).toBe(false);
  });

  test("a near-deadline invocation drains first and does not start catch-up after the reserve is crossed", async () => {
    process.env.SEARCH_JOBS_ENABLED = "1";
    process.env.SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED = "true";
    const { sql, db, transact } = recordingDb();
    const rt = {
      env: lambdaEnv({ ...BASE, SEARCH_INDEX_ENABLED: "1", SEARCH_JOBS_ENABLED: "1", SEARCH_JOBS_EVIDENCE_CATCH_UP_ENABLED: "true" }),
      deps: { pointer: { db, reader: { provider: "s3" } }, search: { transact } },
    } as unknown as Runtime;
    let checks = 0;
    const handler = createPipelineLambdaHandler({ loadRuntime: async () => rt });

    expect(await handler({ searchJobs: true } as never, {
      getRemainingTimeInMillis: () => ++checks <= 2 ? 65_000 : 50_000,
    } as never)).toEqual({ ok: true });
    expect(sql.some((s) => s.includes("claim_search_probe_v1"))).toBe(true);
    expect(sql.some((s) => s.includes("claim_search_jobs_v1"))).toBe(true);
    expect(sql.some((s) => s.includes("work_group_evidence_catch_up_run_v1"))).toBe(false);
  });
});
