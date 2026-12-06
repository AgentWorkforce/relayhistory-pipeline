import { describe, expect, spyOn, test } from "bun:test";
import { existsSync, mkdtempSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { composeSearchService } from "../../shared/search-composition.ts";
import { postgresSearchState } from "../postgres-search-state.ts";
import { writerTransactionSql } from "../transaction-sql.ts";
import {
  consumerServiceConfig,
  consumerServiceEnabled,
  consumerSearchPreReadFromEnv,
  consumerSkipOriginBucketFromEnv,
  parseConsumerSecret,
  strictMinutes,
} from "../consumer-config.ts";
import {
  bootstrapCheckOwner,
  bootstrapLock,
  ensureServiceTables,
  runBootstrap,
  stripPsqlMeta,
} from "../consumer-bootstrap.ts";
import { STREAM_READ_CEILING, searchIndexStagedStartup } from "../search-index.ts";
import {
  assertRuntimeIdentity,
  assertSearchTenantGate,
  assertServiceSchema,
  assertStagedStartupSchema,
  clearUnhealthyFile,
  collectFreshnessSend,
  completedDiscoveryProgress,
  computeSince,
  createConsumerPoller,
  DISCOVERY_PAGES_PER_TICK,
  DISCOVERY_HEAD_PAGES_PER_TICK,
  deletePending,
  gateDeferredSends,
  HIGH_WATER_MARGIN_MS,
  loadHighWaterMark,
  loadDiscoveryCursor,
  loadPendingDeferred,
  loadPendingDue,
  loadPendingMap,
  loadReconcileCursor,
  makeDedupe,
  MAX_ATTEMPTS,
  MAX_CONSECUTIVE_TICK_FAILURES,
  nextFailureCount,
  pendingKey,
  pollSince,
  reconcileMeta,
  reconcileStaleProjections,
  reconcileTombstonedScopes,
  consumerLoginRefusalMessage,
  CONSUMER_RUNTIME_ROLE,
  refuseStartupOptions,
  retryDelayMs,
  reservePending,
  runConsumerTick,
  selectResumeCursor,
  selectPollCursor,
  shouldSkipDeadLetter,
  storeHighWaterMark,
  storeDiscoveryCursor,
  storePending,
  storeReconcileCursor,
  scoreFailedAttempt,
  scoreRequeuedAttempt,
  serve,
  writerComposition,
  outputFactsDeps,
  type ConsumerTickIo,
} from "../consumer-service.ts";
import {
  INGEST_LOGIN_IDENTITY_SQL,
  INGEST_LOGIN_PG16_SQL,
} from "../../session-ingest/ingest-login.ts";
import { refuseEnvOptions, reconcileRecent, supabasePool } from "../lambda.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { TenantRunner } from "../../session-read-api/liveness.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import { postgresOutputFactsStore } from "../output-facts-store.ts";
import { SESSIONS_FUNCTION_GATE_SQL } from "../../shared/db.ts";
import {
  CONSUMER_RUNTIME_FUNCTIONS,
  CONSUMER_RUNTIME_FUNCTIONS_ROLE,
  RUNTIME_APPLICATION_FUNCTIONS,
} from "../../hoopdb/migrate-guards.ts";

const SECRET = JSON.stringify({ hoopdb_url: "postgresql://owner:secret@postgres:5432/hoopdb" });

function env(overrides: Record<string, string | undefined> = {}): NodeJS.ProcessEnv {
  return {
    RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER: "true",
    RELAYHISTORY_PIPELINE_CONSUMER_SECRET: SECRET,
    SESSION_POSTGRES_TLS_PROFILE: "custom-ca",
    SESSION_POSTGRES_CA_FILE: "/run/tls/ca.crt",
    SESSION_POSTGRES_CA_SHA256: "ab".repeat(32),
    SEARCH_INDEX_BACKEND: "postgres",
    SEARCH_INDEX_POSTGRES_BACKEND_ID: "selfhost-pg",
    READ_API_COMPLETE_SINCE: "epoch",
    PIPELINE_KEY_PREFIX: "96bulls",
    ...overrides,
  };
}

const asDb = (pg: PGlite): SqlExecutor => ({
  query: async <R>(text: string, params?: unknown[]): Promise<{ rows: R[] }> => {
    const r = await pg.query(text, params as unknown[]);
    return { rows: r.rows as R[] };
  },
});

/**
 * TEST SEAM (labelled): PGlite leaves pg_stat_activity.usename and
 * system_user NULL on every backend (probed: SET SESSION AUTHORIZATION
 * rewrites session_user/current_user but neither signal follows), so a
 * genuine simulated login can never pass the shared login-identity
 * assertion there. This wraps the executor and answers the two shared
 * login-identity statements with the given backend identity, while every
 * other statement — role attributes, both membership directions, server
 * version — runs against the real catalog. Mirrors the labelled seam in
 * buffered-feed-login.postgres.test.ts. The real (unseamed) signals are
 * covered by session-consumer-writer.postgres.test.ts on real Postgres.
 */
const asIdentityDb = (pg: PGlite, backendUser = CONSUMER_RUNTIME_ROLE, systemUser: string | null = `SCRAM-SHA-256:${CONSUMER_RUNTIME_ROLE}`): SqlExecutor => {
  const inner = asDb(pg);
  return {
    query: async <R>(text: string, params?: unknown[]): Promise<{ rows: R[] }> => {
      if (text === INGEST_LOGIN_IDENTITY_SQL) {
        const real = await inner.query<Record<string, unknown>>(text, params);
        return { rows: real.rows.map((row) => ({ ...row, backend_user: backendUser })) as R[] };
      }
      if (text === INGEST_LOGIN_PG16_SQL) return { rows: [{ system_user: systemUser } as R] };
      return inner.query<R>(text, params);
    },
  };
};

describe("consumer service flag", () => {
  for (const raw of [undefined, "", "false"]) {
    test(`dormant for ${JSON.stringify(raw)} without reading anything else`, () => {
      expect(consumerServiceEnabled({ RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER: raw })).toBe(false);
      expect(consumerServiceConfig({ RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER: raw })).toEqual({ enabled: false });
    });
  }
  test("anything but exactly true fails loudly", () => {
    expect(() => consumerServiceEnabled({ RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER: " True " })).toThrow(
      "RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER must be true or false",
    );
    expect(() => consumerServiceEnabled({ RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER: "1" })).toThrow(
      "RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER must be true or false",
    );
  });
});

describe("consumer service config", () => {
  test("RELAYHISTORY_SELFHOST_OUTPUT_FACTS: exactly true enables the Postgres facts store; anything else is off, never an error", () => {
    expect(consumerServiceConfig(env())).toMatchObject({ enabled: true, outputFacts: false });
    expect(consumerServiceConfig(env({ RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true" }))).toMatchObject({ enabled: true, outputFacts: true });
    for (const raw of ["", "false", "TRUE", " true", "true ", "1", "yes"])
      expect(consumerServiceConfig(env({ RELAYHISTORY_SELFHOST_OUTPUT_FACTS: raw }))).toMatchObject({ enabled: true, outputFacts: false });
    // Dormant consumer: the facts flag is not even read.
    expect(consumerServiceConfig({ RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true" })).toEqual({ enabled: false });
    // The search deps carry the store only when on: off means indexSearchScope calls no facts function.
    expect(outputFactsDeps({ outputFacts: false })).toEqual({});
    expect("outputFactsStore" in outputFactsDeps({ outputFacts: false })).toBe(false);
    expect(outputFactsDeps({ outputFacts: true })).toEqual({ outputFactsStore: postgresOutputFactsStore });
  });
  test("MESSAGE_ORIGIN_LABELS_ENABLED: exactly true labels index rows; anything else is off, never an error", () => {
    expect(consumerServiceConfig(env())).toMatchObject({ enabled: true, originLabels: false });
    expect(consumerServiceConfig(env({ MESSAGE_ORIGIN_LABELS_ENABLED: "true" }))).toMatchObject({ enabled: true, originLabels: true });
    for (const raw of ["", "false", "TRUE", " true", "1", "on"])
      expect(consumerServiceConfig(env({ MESSAGE_ORIGIN_LABELS_ENABLED: raw }))).toMatchObject({ enabled: true, originLabels: false });
  });
  test("SEARCH_INDEX_PREREAD_ENABLED: exact true is on, false/unset is off, malformed refuses; dormant reads nothing", () => {
    expect(consumerServiceConfig(env())).toMatchObject({ enabled: true, searchPreRead: false });
    expect(consumerServiceConfig(env({ SEARCH_INDEX_PREREAD_ENABLED: "true" }))).toMatchObject({ enabled: true, searchPreRead: true });
    for (const raw of [undefined, "", "false"]) expect(consumerSearchPreReadFromEnv({ SEARCH_INDEX_PREREAD_ENABLED: raw })).toBe(false);
    for (const raw of ["1", "TRUE", " true", "on"])
      expect(() => consumerServiceConfig(env({ SEARCH_INDEX_PREREAD_ENABLED: raw }))).toThrow("SEARCH_INDEX_PREREAD_ENABLED must be true or false");
    expect(consumerServiceConfig({ SEARCH_INDEX_PREREAD_ENABLED: "nope" })).toEqual({ enabled: false });
  });
  test("SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED: exact true is on, false/unset is off, malformed refuses; dormant reads nothing", () => {
    expect(consumerServiceConfig(env())).toMatchObject({ enabled: true, pointerSkipOriginBucket: false });
    expect(consumerServiceConfig(env({ SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED: "false" }))).toMatchObject({ enabled: true, pointerSkipOriginBucket: false });
    expect(consumerServiceConfig(env({ SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED: "true" }))).toMatchObject({ enabled: true, pointerSkipOriginBucket: true });
    for (const raw of [undefined, "", "false"]) expect(consumerSkipOriginBucketFromEnv({ SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED: raw })).toBe(false);
    for (const raw of ["1", "TRUE", " true", "on"])
      expect(() => consumerServiceConfig(env({ SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED: raw }))).toThrow("SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED must be true or false");
    expect(consumerServiceConfig({ SESSION_POINTER_SKIP_ORIGIN_BUCKET_ENABLED: "nope" })).toEqual({ enabled: false });
  });
  test("serve() logs the streaming reconcile startup line before any connection opens", async () => {
    // serve() resolves SEARCH_INDEX_STREAMING_ENABLED and logs it before refusing a mismatched
    // HOOPDB_URL, the first startup check after it: no pool, no network.
    const startup = async (overrides: Record<string, string | undefined>) => {
      const lines: Array<Record<string, unknown>> = [];
      const capture = (chunk: string | Uint8Array) => {
        for (const line of String(chunk).split("\n")) if (line.startsWith("{")) lines.push(JSON.parse(line) as Record<string, unknown>);
        return true;
      };
      const out = spyOn(process.stdout, "write").mockImplementation(capture as typeof process.stdout.write);
      const err = spyOn(process.stderr, "write").mockImplementation(capture as typeof process.stderr.write);
      try {
        await expect(serve(env({ HOOPDB_URL: "postgresql://other@postgres:5432/hoopdb", ...overrides }))).rejects.toThrow(
          "HOOPDB_URL must match the consumer secret hoopdb_url",
        );
      } finally {
        out.mockRestore();
        err.mockRestore();
      }
      return lines.filter((l) => String(l.message).includes("streaming reconcile"));
    };
    // Output facts with the staged reconcile explicitly off: off, one info line naming why (the pre-staged answer).
    expect(await startup({ RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true", SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "false" })).toEqual([
      expect.objectContaining({
        level: "info",
        message: expect.stringContaining("streaming reconcile off"),
        service: expect.any(String),
        streaming: "off",
        reason: "output_facts",
      }),
    ]);
    // Both budgets at their floors: on, one warning with the budgets.
    expect(await startup({ SEARCH_INDEX_STREAM_MAX_READ_BYTES: "256MiB", SEARCH_INDEX_STREAM_MAX_READ_EVENTS: "400000" })).toEqual([
      expect.objectContaining({
        level: "warn",
        message: expect.stringContaining("streaming reconcile on"),
        max_read_bytes: 256 * 1024 * 1024,
        max_read_events: 400_000,
        largest_streamed_scope_bytes: 64 * 1024 * 1024,
        largest_streamed_scope_events: 100_000,
      }),
    ]);
    // On at the default budgets, and explicitly off: no streaming line. With output facts and the staged
    // reconcile on by default, streaming is on too (the staged run carries the facts): no line either.
    expect(await startup({})).toEqual([]);
    expect(await startup({ RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true" })).toEqual([]);
    expect(await startup({ SEARCH_INDEX_STREAMING_ENABLED: "false", RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true" })).toEqual([]);
    // A malformed flag fails startup before the log line or any connection.
    await expect(serve(env({ SEARCH_INDEX_STREAMING_ENABLED: "1" }))).rejects.toThrow("SEARCH_INDEX_STREAMING_ENABLED must be true or false");
  });
  test("serve() resolves SEARCH_INDEX_STAGED_RECONCILE_ENABLED before any connection opens", async () => {
    // As the streaming line above: the staged line is logged, or the flag refused, before the
    // HOOPDB_URL mismatch check, so no pool and no network.
    const startup = async (overrides: Record<string, string | undefined>) => {
      const lines: Array<Record<string, unknown>> = [];
      const capture = (chunk: string | Uint8Array) => {
        for (const line of String(chunk).split("\n")) if (line.startsWith("{")) lines.push(JSON.parse(line) as Record<string, unknown>);
        return true;
      };
      const out = spyOn(process.stdout, "write").mockImplementation(capture as typeof process.stdout.write);
      const err = spyOn(process.stderr, "write").mockImplementation(capture as typeof process.stderr.write);
      try {
        await expect(serve(env({ HOOPDB_URL: "postgresql://other@postgres:5432/hoopdb", ...overrides }))).rejects.toThrow(
          "HOOPDB_URL must match the consumer secret hoopdb_url",
        );
      } finally {
        out.mockRestore();
        err.mockRestore();
      }
      return lines.filter((l) => String(l.message).includes("staged"));
    };
    // Explicitly off: no line at all.
    expect(await startup({ SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "false" })).toEqual([]);
    expect(await startup({ SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "false", RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true" })).toEqual([]);
    // Unset or "" (the default since Phase 3 slice 4): on, before any connection opens, one line.
    for (const byDefault of [{}, { SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "" }, { RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true" }])
      expect(await startup(byDefault)).toEqual([
        expect.objectContaining({
          level: "info",
          message: "pipeline consumer staged reconcile on by default (keyed records cap 500000; SEARCH_INDEX_STAGED_RECONCILE_ENABLED=false turns it off)",
          state: "on",
          service: "session-pipeline-consumer",
        }),
      ]);
    // Unset with streaming explicitly off: off, one info line, no failure.
    expect(await startup({ SEARCH_INDEX_STREAMING_ENABLED: "false" })).toEqual([
      expect.objectContaining({ level: "info", message: expect.stringContaining("staged reconcile off: SEARCH_INDEX_STREAMING_ENABLED=false"), state: "off", reason: "streaming_off" }),
    ]);
    expect(await startup({ SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "true" })).toEqual([
      expect.objectContaining({ level: "info", message: "pipeline consumer staged reconcile on (keyed records cap 500000)", state: "on", service: "session-pipeline-consumer" }),
    ]);
    const refused = (overrides: Record<string, string>) => serve(env(overrides));
    await expect(refused({ SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "1" })).rejects.toThrow("SEARCH_INDEX_STAGED_RECONCILE_ENABLED must be true or false");
    await expect(refused({ SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "true", SEARCH_INDEX_STREAMING_ENABLED: "false" })).rejects.toThrow(
      "SEARCH_INDEX_STAGED_RECONCILE_ENABLED=true requires the streaming reconcile on",
    );
    // With output facts (slice 2c): streaming resolves on and the staged run starts, the facts staged by its hooks.
    expect(await startup({ SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "true", RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true" })).toEqual([
      expect.objectContaining({ level: "info", message: "pipeline consumer staged reconcile on (keyed records cap 500000)", state: "on", service: "session-pipeline-consumer" }),
    ]);
    // Streaming explicitly off still refuses it, facts or not.
    await expect(refused({ SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "true", SEARCH_INDEX_STREAMING_ENABLED: "false", RELAYHISTORY_SELFHOST_OUTPUT_FACTS: "true" })).rejects.toThrow(
      "SEARCH_INDEX_STAGED_RECONCILE_ENABLED=true requires the streaming reconcile on",
    );
  });
  test("the staged startup schema checks: on (explicitly or by default) queries the 062110 writers, and the 062140 ones with output facts; off queries nothing", async () => {
    const recorder = (missing: boolean) => {
      const queries: unknown[][] = [];
      const db = { query: async (_sql: string, params?: unknown[]) => { queries.push(params ?? []); return { rows: missing ? [{ fn: "x" }] : [] }; } } as never;
      return { db, queries };
    };
    const fns = (q: unknown[][]) => q.flatMap((p) => (p[0] as string[]) ?? []);
    for (const env of [{}, { SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "true" }]) {
      const staged = searchIndexStagedStartup(env, STREAM_READ_CEILING, true).staged;
      expect(staged).toBeDefined();
      const without = recorder(false);
      await assertStagedStartupSchema(without.db, staged, false);
      expect(fns(without.queries).every((f) => f.startsWith("sessions.search_reconcile_"))).toBe(true);
      expect(without.queries).toHaveLength(1);
      const withFacts = recorder(false);
      await assertStagedStartupSchema(withFacts.db, staged, true);
      expect(withFacts.queries).toHaveLength(2);
      expect(fns(withFacts.queries).some((f) => f.startsWith("sessions.staged_facts_"))).toBe(true);
      // A missing writer fails startup, naming the migration (as an explicit "true" always did).
      await expect(assertStagedStartupSchema(recorder(true).db, staged, false)).rejects.toThrow("20261105062110_search_reconcile_staging.sql");
      // True under the default as under an explicit "true": it names the default and the off switch.
      await expect(assertStagedStartupSchema(recorder(true).db, staged, false)).rejects.toThrow(
        "pipeline consumer: the staged reconcile is on (the default; SEARCH_INDEX_STAGED_RECONCILE_ENABLED=false turns it off) and requires migration 20261105062110_search_reconcile_staging.sql (missing sessions.search_reconcile_* functions)",
      );
    }
    for (const env of [{ SEARCH_INDEX_STAGED_RECONCILE_ENABLED: "false" }, { SEARCH_INDEX_STREAMING_ENABLED: "false" }]) {
      const off = recorder(false);
      await assertStagedStartupSchema(off.db, searchIndexStagedStartup(env, undefined, true).staged, true);
      expect(off.queries).toEqual([]);
    }
  });
  test("minimal valid config enables with the reader floor", () => {
    const config = consumerServiceConfig(env());
    expect(config).toMatchObject({ enabled: true, backendId: "selfhost-pg", keyPrefix: "96bulls", floorMs: 0 });
  });
  test("floor follows READ_API_COMPLETE_SINCE and refuses junk", () => {
    expect(consumerServiceConfig(env({ READ_API_COMPLETE_SINCE: "2026-01-01T00:00:00Z" }))).toMatchObject({
      floorMs: Date.parse("2026-01-01T00:00:00Z"),
    });
    expect(() => consumerServiceConfig(env({ READ_API_COMPLETE_SINCE: undefined }))).toThrow(
      "READ_API_COMPLETE_SINCE",
    );
    expect(() => consumerServiceConfig(env({ READ_API_COMPLETE_SINCE: "yesterday" }))).toThrow(
      "READ_API_COMPLETE_SINCE",
    );
  });
  test("TLS profile is required explicitly (no silent supabase pin)", () => {
    expect(() => consumerServiceConfig(env({ SESSION_POSTGRES_TLS_PROFILE: undefined }))).toThrow(
      "SESSION_POSTGRES_TLS_PROFILE",
    );
    expect(consumerServiceConfig(env({ SESSION_POSTGRES_TLS_PROFILE: "supabase" }))).toMatchObject({ enabled: true });
  });
  test("secret is required and named", () => {
    expect(() => consumerServiceConfig(env({ RELAYHISTORY_PIPELINE_CONSUMER_SECRET: undefined }))).toThrow(
      "RELAYHISTORY_PIPELINE_CONSUMER_SECRET",
    );
    expect(() => consumerServiceConfig(env({ RELAYHISTORY_PIPELINE_CONSUMER_SECRET: "nope" }))).toThrow(
      "pipeline consumer secret is not JSON",
    );
    expect(() => consumerServiceConfig(env({ RELAYHISTORY_PIPELINE_CONSUMER_SECRET: "{}" }))).toThrow(
      "pipeline consumer secret has no hoopdb_url",
    );
  });
  test("hosted clickhouse block is refused", () => {
    const secret = JSON.stringify({ hoopdb_url: "postgresql://o@h/db", clickhouse: { url: "http://ch", user: "u", password: "p", database: "d" } });
    expect(() => parseConsumerSecret(secret)).toThrow("must not carry a clickhouse block");
  });
  test("only the postgres and opensearch backends are accepted", () => {
    expect(consumerServiceConfig(env({ SEARCH_INDEX_BACKEND: "opensearch" }))).toMatchObject({ enabled: true, searchBackend: "opensearch" });
    const v1 = consumerServiceConfig(env({ SEARCH_INDEX_BACKEND: "opensearch" }));
    const v2 = consumerServiceConfig(env({ SEARCH_INDEX_BACKEND: "opensearch", SEARCH_INDEX_OPENSEARCH_INDEX_VERSION: "2" }));
    if (!v1.enabled || !v2.enabled) throw new Error("expected enabled test consumers");
    expect(v2.backendId).toBe(`${v1.backendId}.v2`);
    expect(() => consumerServiceConfig(env({ SEARCH_INDEX_BACKEND: undefined }))).toThrow(
      "SEARCH_INDEX_BACKEND must be postgres",
    );
    expect(() => consumerServiceConfig(env({ SEARCH_INDEX_BACKEND: "clickhouse" }))).toThrow(
      "SEARCH_INDEX_BACKEND must be postgres",
    );
  });
  test("backend id and key prefix are required and named", () => {
    expect(() => consumerServiceConfig(env({ SEARCH_INDEX_POSTGRES_BACKEND_ID: undefined }))).toThrow(
      "SEARCH_INDEX_POSTGRES_BACKEND_ID",
    );
    expect(() => consumerServiceConfig(env({ PIPELINE_KEY_PREFIX: undefined }))).toThrow("PIPELINE_KEY_PREFIX");
  });
  test("a trailing org-shaped prefix segment fails startup instead of doubling the org", () => {
    expect(() => consumerServiceConfig(env({ PIPELINE_KEY_PREFIX: "96bulls/org_1" }))).toThrow(
      "PIPELINE_KEY_PREFIX must be the bare deployment base",
    );
    expect(() => consumerServiceConfig(env({ PIPELINE_KEY_PREFIX: "96bulls/org-a" }))).toThrow(
      "PIPELINE_KEY_PREFIX must be the bare deployment base",
    );
    expect(consumerServiceConfig(env({ PIPELINE_KEY_PREFIX: "backups/96bulls" }))).toMatchObject({
      keyPrefix: "backups/96bulls",
    });
    expect(consumerServiceConfig(env())).toMatchObject({ keyPrefix: "96bulls" });
  });
  test("fanout postgres is refused: the consumer is terminal", () => {
    expect(consumerServiceConfig(env())).toMatchObject({ enabled: true, fanout: "off" });
    expect(() => consumerServiceConfig(env({ PIPELINE_FANOUT: "postgres" }))).toThrow(
      "PIPELINE_FANOUT must be off",
    );
    expect(() => consumerServiceConfig(env({ PIPELINE_FANOUT: "sqs" }))).toThrow(
      "PIPELINE_FANOUT must be off",
    );
  });
  test("knobs are strict positive integers", () => {
    expect(strictMinutes({}, "X", 30)).toBe(30);
    expect(strictMinutes({ X: "" }, "X", 30)).toBe(30);
    expect(strictMinutes({ X: "5" }, "X", 30)).toBe(5);
    for (const bad of ["abc", "0", "-1", "5m", "1.5"]) {
      expect(() => strictMinutes({ X: bad }, "X", 30)).toThrow("X must be an integer number of minutes");
    }
    expect(() => consumerServiceConfig(env({ PIPELINE_RECONCILE_LOOKBACK_MINUTES: "nope" }))).toThrow(
      "PIPELINE_RECONCILE_LOOKBACK_MINUTES",
    );
  });
  test("lookback must exceed the poll cadence", () => {
    expect(() =>
      consumerServiceConfig(env({ PIPELINE_RECONCILE_LOOKBACK_MINUTES: "5", CONSUMER_RECONCILE_EVERY_MINUTES: "5" })),
    ).toThrow("must be greater than");
  });
});

describe("writer composition", () => {
  test("valid backend id composes with the shared floor", () => {
    expect(writerComposition("selfhost-pg", 0).registry.registered()).toContain("postgres");
  });
  test("malformed backend id fails at binding time, before any write", () => {
    const sql = { query: async () => ({ rows: [] }) };
    expect(() =>
      composeSearchService(
        writerComposition("bad id;--", 0),
        { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql, secrets: undefined },
        "writer",
      ),
    ).toThrow("search state configuration invalid");
  });
});

function tickIo(
  consume: ConsumerTickIo["consume"],
  reconcileBodies: string[] = [],
  staleBodies: string[] = [],
): ConsumerTickIo & { calls: string[][] } {
  const calls: string[][] = [];
  return {
    calls,
    pending: [],
    requeued: [],
    reconcile: async (send, since) => {
      expect(since).toBeInstanceOf(Date);
      for (const body of reconcileBodies) await send(body);
      return { enqueued: reconcileBodies.length, complete: true };
    },
    checkFreshness: async (send) => {
      for (const body of staleBodies) await send(body);
      return { stale: staleBodies.length, tombstoned: 0, overflow: false };
    },
    consume: async (records) => {
      calls.push(records.map((r) => r.body));
      return consume(records);
    },
  };
}

const ok = () => Promise.resolve({ batchItemFailures: [] as { itemIdentifier: string }[] });

describe("consumer tick", () => {
  test("busy polls run after one minute and never exceed two active ticks", async () => {
    let now = 1_000_000;
    const releases: Array<() => void> = [];
    const launched: number[] = [];
    const poller = createConsumerPoller(5 * 60_000, async (generation) => {
      launched.push(generation);
      await new Promise<void>((resolve) => { releases.push(resolve); });
    }, () => now);
    poller.poll();
    await Promise.resolve();
    now += 59_000;
    poller.poll();
    expect(launched).toEqual([1]);
    now += 1_000;
    poller.poll();
    await Promise.resolve();
    expect(launched).toEqual([1, 2]);
    now += 60_000;
    poller.poll();
    expect(launched).toEqual([1, 2]);
    releases.forEach((release) => release());
    for (let i = 0; i < 5 && poller.active(); i++) await Promise.resolve();
    expect(poller.active()).toBe(0);
    // A new upload can land just after the last overlap listing. Keep the
    // one-minute cadence briefly even though the long scope has finished.
    now += 60_000;
    poller.poll();
    await Promise.resolve();
    expect(launched).toEqual([1, 2, 3]);
    releases[2]!();
  });
  test("collects reconcile bodies and consumes them once", async () => {
    const io = tickIo(ok, [`{"reconcile":{"key":"a"}}`, `{"reconcile":{"key":"b"}}`]);
    const summary = await runConsumerTick(io, new Date("2026-11-01T00:00:00Z"));
    expect(io.calls).toHaveLength(1);
    expect(io.calls[0]).toHaveLength(2);
    expect(summary).toMatchObject({ collected: 2, failed: 0, requeued: 0, pending: 0, stale: 0, tombstoned: 0, complete: true });
    expect(summary.failedItems).toEqual([]);
  });
  test("stale sessions join the same batch and block completion", async () => {
    const io = tickIo(ok, [`{"reconcile":{"key":"a"}}`], [`{"reconcile":{"key":"stale"}}`]);
    const summary = await runConsumerTick(io, new Date());
    expect(summary).toMatchObject({ collected: 2, stale: 1, complete: false });
    expect(io.calls[0]).toContain(`{"reconcile":{"key":"stale"}}`);
  });
  test("failures return to pending and are retried next tick", async () => {
    let failOpen = true;
    const io = tickIo(
      async (records) => {
        if (failOpen && records[0]?.body.includes("flaky")) {
          failOpen = false;
          return { batchItemFailures: [{ itemIdentifier: records[0]!.messageId }] };
        }
        return ok();
      },
      [`{"reconcile":{"key":"flaky"}}`],
    );
    const first = await runConsumerTick(io, new Date());
    expect(first).toMatchObject({ collected: 1, failed: 1, pending: 1, complete: false });
    expect(first.failedKeys).toEqual(["flaky"]);
    expect(first.failedItems).toEqual([{ key: "flaky" }]);
    const second = await runConsumerTick({ ...io, reconcile: async () => ({ enqueued: 0, complete: true }) }, new Date());
    expect(second).toMatchObject({ collected: 1, failed: 0, pending: 0, complete: true });
    expect(io.calls).toHaveLength(2);
    expect(io.calls[1]).toEqual([`{"reconcile":{"key":"flaky"}}`]);
  });
  test("busy requeues are tracked separately and block completion", async () => {
    const io = tickIo(ok, [`{"reconcile":{"key":"hot"}}`]);
    io.consume = async (records) => {
      for (const record of records) io.requeued.push(record.body);
      return ok();
    };
    const summary = await runConsumerTick(io, new Date());
    expect(summary).toMatchObject({ requeued: 1, pending: 1, complete: false });
    expect(summary.requeuedKeys).toEqual(["hot"]);
  });
  test("a newer successful revision beats an older failed one for the same key", async () => {
    // Pre-consume collapse keeps only the last invocation per key, so the
    // failure below names the consumed (newer) revision only: per-key outcome
    // is the final revision's, and the tick completes.
    const io = tickIo(async (records) => {
      const failures = records
        .filter((r) => r.body.includes('"e1"'))
        .map((r) => ({ itemIdentifier: r.messageId }));
      return { batchItemFailures: failures };
    }, [`{"reconcile":{"key":"k","etag":"e1"}}`, `{"reconcile":{"key":"k","etag":"e2"}}`]);
    const summary = await runConsumerTick(io, new Date());
    expect(summary.failedKeys).toEqual([]);
    expect(summary.consumedKeys).toEqual(["k"]);
    expect(summary).toMatchObject({ failed: 0, complete: true });
    expect(io.pending).toEqual([]);
  });
  test("dedupe drops dead bodies before consume", async () => {
    const io = tickIo(ok, [`{"reconcile":{"key":"dead"}}`, `{"reconcile":{"key":"live"}}`]);
    io.dedupe = async (bodies) => bodies.filter((b) => !b.includes("dead"));
    const summary = await runConsumerTick(io, new Date());
    expect(io.calls[0]).toEqual([`{"reconcile":{"key":"live"}}`]);
    expect(summary).toMatchObject({ collected: 2, complete: true });
  });
  test("a batch error fails every body and reports for rethrow", async () => {
    const io = tickIo(
      async () => {
        throw Object.assign(new Error("store down"), { code: "store_unavailable" });
      },
      [`{"reconcile":{"key":"a"}}`],
    );
    const summary = await runConsumerTick(io, new Date());
    // Every body counts as failed (so the service persists an attempt for
    // each) and the error is reported for the service to count and rethrow.
    expect(summary).toMatchObject({ collected: 1, failed: 1, complete: false });
    expect((summary.batchError as Error).message).toBe("store down");
    expect(summary.failedKeys).toEqual(["a"]);
    expect(summary.failedItems).toEqual([{ key: "a" }]);
    expect(io.pending).toEqual([`{"reconcile":{"key":"a"}}`]);
  });
  test("a listing error propagates and keeps pending intact", async () => {
    const io = tickIo(ok);
    io.pending.push(`{"reconcile":{"key":"kept"}}`);
    io.reconcile = async () => {
      throw Object.assign(new Error("locker down"), { code: "locker_unavailable" });
    };
    await expect(runConsumerTick(io, new Date())).rejects.toThrow("locker down");
    expect(io.pending).toEqual([`{"reconcile":{"key":"kept"}}`]);
    expect(io.calls).toHaveLength(0);
  });
  test("an incomplete reconcile chain is reported, not completed", async () => {
    const io = tickIo(ok, [`{"reconcile":{"key":"a"}}`]);
    io.reconcile = async (send) => {
      await send(`{"reconcile":{"key":"a"}}`);
      return { enqueued: 1, complete: false };
    };
    const summary = await runConsumerTick(io, new Date());
    expect(summary).toMatchObject({ collected: 1, failed: 0, complete: false, overflow: true });
  });
  test("freshness overflow blocks completion", async () => {
    const io = tickIo(ok);
    io.checkFreshness = async () => ({ stale: 0, tombstoned: 0, overflow: true });
    const summary = await runConsumerTick(io, new Date());
    expect(summary).toMatchObject({ overflow: true, complete: false });
  });
  test("tombstoned sessions block completion until erased", async () => {
    const io = tickIo(ok);
    io.checkFreshness = async (send) => {
      await send(`{"reconcile":{"key":"tombed"}}`);
      return { stale: 0, tombstoned: 1, overflow: false };
    };
    const summary = await runConsumerTick(io, new Date());
    expect(summary).toMatchObject({ tombstoned: 1, complete: false });
    expect(io.calls[0]).toContain(`{"reconcile":{"key":"tombed"}}`);
  });
  test("succeeded identities cover only consumed bodies, never skipped ones", async () => {
    const io = tickIo(ok, [
      `{"reconcile":{"key":"skipped"}}`,
      `{"reconcile":{"key":"consumed","etag":"e1"}}`,
    ]);
    // The skipped body was never consumed, so it must not count as succeeded.
    io.dedupe = async (bodies) => bodies.filter((b) => !b.includes("skipped"));
    const summary = await runConsumerTick(io, new Date());
    expect(summary.consumedKeys).toEqual(["consumed"]);
    expect(summary).toMatchObject({ collected: 2, failed: 0, complete: true });
  });
  test("requeues carry the consumed revision and park the revision body", async () => {
    const io = tickIo(ok, [`{"reconcile":{"key":"hot","etag":"e3"}}`]);
    io.consume = async (records) => {
      for (const record of records) io.requeued.push(JSON.stringify({ reconcile: { key: "hot" } }));
      return ok();
    };
    const summary = await runConsumerTick(io, new Date());
    expect(summary.requeuedKeys).toEqual(["hot"]);
    // The etag-less callback body is replaced by the consumed revision for
    // both accounting and the parked retry.
    expect(summary.requeuedItems).toEqual([{ key: "hot", etag: "e3" }]);
    expect(io.pending).toEqual([`{"reconcile":{"key":"hot","etag":"e3"}}`]);
  });
  test("reconcile cursor passes through the tick summary", async () => {
    const io = tickIo(ok);
    io.reconcile = async (send) => {
      await send(`{"reconcile":{"key":"a"}}`);
      return { enqueued: 1, complete: false, nextCursor: "c1" };
    };
    const summary = await runConsumerTick(io, new Date());
    expect(summary.nextCursor).toBe("c1");
    expect(summary).toMatchObject({ complete: false, overflow: true });
  });
  test("a duplicate key scores and parks once, on its newest revision", async () => {
    // A due retry (etag e1) arrives first, then the listing's current
    // revision (e2). An etag-less busy requeue for the e2 invocation must
    // carry e2, not the stale first-seen e1.
    const io = tickIo(ok, [
      `{"reconcile":{"key":"hot","etag":"e1"}}`,
      `{"reconcile":{"key":"hot","etag":"e2"}}`,
    ]);
    io.consume = async (records) => {
      for (const record of records) io.requeued.push(JSON.stringify({ reconcile: { key: "hot" } }));
      return ok();
    };
    const summary = await runConsumerTick(io, new Date());
    expect(summary.requeuedKeys).toEqual(["hot"]);
    expect(summary.requeuedItems).toEqual([{ key: "hot", etag: "e2" }]);
    expect(io.pending).toEqual([`{"reconcile":{"key":"hot","etag":"e2"}}`]);
    expect(summary).toMatchObject({ failed: 0, requeued: 1, complete: false });
  });
  test("an unversioned freshness re-send never discards the listing revision", async () => {
    // Production order per tick: due, listing, then freshness. A due retry
    // (e1), the listing's current revision (e2), then a revision-less
    // freshness re-send of the same key: the collapse must keep e2 (a busy
    // or failure parks and scores e2), not the last-positioned unversioned
    // body.
    const io = tickIo(
      ok,
      [
        `{"reconcile":{"key":"hot","etag":"e1"}}`,
        `{"reconcile":{"key":"hot","etag":"e2"}}`,
      ],
      [`{"reconcile":{"key":"hot"}}`],
    );
    const consumed: string[][] = [];
    io.consume = async (records) => {
      consumed.push(records.map((r) => r.body));
      for (const record of records) io.requeued.push(JSON.stringify({ reconcile: { key: "hot" } }));
      return ok();
    };
    const summary = await runConsumerTick(io, new Date());
    expect(consumed).toEqual([[`{"reconcile":{"key":"hot","etag":"e2"}}`]]);
    expect(summary.requeuedKeys).toEqual(["hot"]);
    expect(summary.requeuedItems).toEqual([{ key: "hot", etag: "e2" }]);
    expect(io.pending).toEqual([`{"reconcile":{"key":"hot","etag":"e2"}}`]);
    expect(summary).toMatchObject({ failed: 0, requeued: 1, complete: false });
  });
});

describe("dead-letter skip rule", () => {
  test("etag-less bodies never revive a dead row; a new revision does", () => {
    const dead = { attempts: 25, dead: true, etag: "e1", version: null };
    // Same revision: skip. Etag-less: skip (it cannot prove it is newer).
    expect(shouldSkipDeadLetter(dead, { key: "k", etag: "e1" })).toBe(true);
    expect(shouldSkipDeadLetter(dead, { key: "k" })).toBe(true);
    // New revision: revive. Live rows and non-reconcile bodies: keep.
    expect(shouldSkipDeadLetter(dead, { key: "k", etag: "e2" })).toBe(false);
    expect(shouldSkipDeadLetter({ attempts: 1, dead: false, etag: "e1", version: null }, { key: "k", etag: "e1" })).toBe(false);
    expect(shouldSkipDeadLetter(dead, null)).toBe(false);
    expect(shouldSkipDeadLetter(undefined, { key: "k" })).toBe(false);
  });
  test("makeDedupe drops dead same-revision and etag-less bodies on real rows", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const at = new Date("2026-11-01T12:00:00Z");
      const past = new Date(at.getTime() - 1000);
      await storePending(db, "b", [
        { manifestKey: "k-dead-same", manifestEtag: "e1", attempts: 25, nextAt: past, lastErrorCode: "x", dead: true },
        { manifestKey: "k-dead-diff", manifestEtag: "e1", attempts: 25, nextAt: past, lastErrorCode: "x", dead: true },
        { manifestKey: "k-live", manifestEtag: "e1", attempts: 2, nextAt: past, lastErrorCode: "x", dead: false },
      ], at);
      const out = await makeDedupe(db, "b")([
        `{"reconcile":{"key":"k-dead-same","etag":"e1"}}`,
        `{"reconcile":{"key":"k-dead-same"}}`,
        `{"reconcile":{"key":"k-dead-diff","etag":"e2"}}`,
        `{"reconcile":{"key":"k-live","etag":"e1"}}`,
        `{"reconcile":{"key":"k-new"}}`,
      ]);
      expect(out).toEqual([
        `{"reconcile":{"key":"k-dead-diff","etag":"e2"}}`,
        `{"reconcile":{"key":"k-live","etag":"e1"}}`,
        `{"reconcile":{"key":"k-new"}}`,
      ]);
    });
  }, 120_000);
  test("failure storage keeps the recorded revision when the failure body has none", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const at = new Date("2026-11-01T12:00:00Z");
      await storePending(db, "b", [
        { manifestKey: "k", manifestEtag: "e9", manifestVersion: "v9", attempts: 3, nextAt: new Date(at.getTime() - 1000), lastErrorCode: "x", dead: false },
      ], at);
      // The retry body carries no revision; the recorded one must survive.
      await storePending(db, "b", [
        { manifestKey: "k", attempts: 4, nextAt: new Date(at.getTime() + 60_000), lastErrorCode: "y", dead: false },
      ], at);
      expect(await loadPendingMap(db, "b", ["k"])).toEqual(new Map([["k", { attempts: 4, dead: false, etag: "e9", version: "v9" }]]));
    });
  }, 120_000);
  test("deferred rows are gated from re-sends but still load", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const at = new Date("2026-11-01T12:00:00Z");
      await storePending(db, "b", [
        { manifestKey: "k-due", attempts: 1, nextAt: new Date(at.getTime() - 1000), lastErrorCode: "x", dead: false },
        { manifestKey: "k-wait", attempts: 1, nextAt: new Date(at.getTime() + 60_000), lastErrorCode: "x", dead: false },
      ], at);
      expect(await loadPendingDeferred(db, "b", at)).toEqual(new Set(["k-wait"]));
      const sent: string[] = [];
      const gated = gateDeferredSends(new Set(["k-wait"]), async (body) => { sent.push(body); });
      await gated.send(`{"reconcile":{"key":"k-wait"}}`);
      await gated.send(`{"reconcile":{"key":"k-due","etag":"e1"}}`);
      expect(sent).toEqual([`{"reconcile":{"key":"k-due","etag":"e1"}}`]);
      expect(gated.skipped()).toBe(1);
    });
  }, 120_000);
  test("reconcile cursor round-trips per backend and clears on completion", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const at = new Date("2026-11-02T00:00:00Z");
      expect(await loadReconcileCursor(db, "b")).toBeNull();
      await storeReconcileCursor(db, "b", { cursor: "c1", since: new Date("2026-11-01T00:00:00Z"), lookbackMinutes: 30, keyPrefix: "p" }, at);
      expect(await loadReconcileCursor(db, "b")).toEqual({ cursor: "c1", since: new Date("2026-11-01T00:00:00Z"), lookbackMinutes: 30, keyPrefix: "p" });
      await storeReconcileCursor(db, "b", null, at);
      expect(await loadReconcileCursor(db, "b")).toBeNull();
    });
  }, 120_000);
  test("busy discovery cursor survives restart and an older poll cannot rewind it", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const since = new Date("2026-11-01T11:30:00Z");
      const first = new Date("2026-11-01T12:00:00Z");
      const later = new Date("2026-11-01T12:01:00Z");
      const done = new Date("2026-11-01T12:02:00Z");
      const state = (cursor: string) => ({ cursor, since, lookbackMinutes: 30, keyPrefix: "p" });
      const discovery = (cursor: string) => ({ ...state(cursor), sweepStartedAt: first });
      await storeReconcileCursor(db, "b", state("main-page"), first);
      await storeDiscoveryCursor(db, "b", discovery("discovery-1"), first);
      expect(selectPollCursor(await loadReconcileCursor(db, "b"), 30, "p", true, await loadDiscoveryCursor(db, "b")))
        .toEqual(state("discovery-1"));
      await storeDiscoveryCursor(db, "b", discovery("discovery-2"), later);
      await storeDiscoveryCursor(db, "b", discovery("stale"), first);
      expect(await loadDiscoveryCursor(db, "b")).toEqual(discovery("discovery-2"));
      expect(await loadReconcileCursor(db, "b")).toEqual(state("main-page"));
      await storeDiscoveryCursor(db, "b", null, done);
      await storeDiscoveryCursor(db, "b", discovery("stale"), later);
      expect(await loadDiscoveryCursor(db, "b")).toBeNull();
      expect(await loadReconcileCursor(db, "b")).toEqual(state("main-page"));
    });
  }, 120_000);
  test("a cursor from another key prefix or window never resumes", async () => {
    const stored = { cursor: "c1", since: new Date("2026-11-01T00:00:00Z"), lookbackMinutes: 30, keyPrefix: "z" };
    // Same window, different prefix: restart, or the new namespace's head is skipped.
    expect(selectResumeCursor(stored, 30, "a")).toBeNull();
    // Same prefix, different window: restart.
    expect(selectResumeCursor(stored, 60, "z")).toBeNull();
    // Exact match resumes.
    expect(selectResumeCursor(stored, 30, "z")).toEqual(stored);
    expect(selectResumeCursor(null, 30, "z")).toBeNull();
    // A fresh discovery chain starts at the head while the original chain
    // keeps its cursor; later discovery polls resume their own cursor.
    expect(selectPollCursor(stored, 30, "z", true)).toBeNull();
    expect(selectPollCursor(stored, 30, "z", true, { ...stored, cursor: "busy-page", sweepStartedAt: new Date("2026-11-02T00:00:00Z") }))
      .toMatchObject({ cursor: "busy-page" });
    expect(selectPollCursor(stored, 30, "z", false)).toEqual(stored);
    const now = new Date("2026-11-02T00:00:00Z").getTime();
    expect(pollSince(now, 30 * 60_000, new Date("2026-10-01T00:00:00Z"), null, true))
      .toEqual(new Date("2026-11-01T23:30:00Z"));
  });
});

describe("reconcile listing resume", () => {
  test("a page-two arrival behind page 32 is found after restart, and the completed long sweep rotates its bound", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const key = (session: string) => `p/testorg/v1/ws=w/m=m/h=h/d=2026/11/01/s=${session}/manifest.json`;
      const item = (session: string, modified = "2026-11-02T00:00:00Z") => ({ key: key(session), size: 1,
        lastModified: new Date(modified), version: { eTag: `"${session}"` }, metadata: {} });
      const pages: Record<string, { items: unknown[]; nextCursor?: string }> = {};
      for (let page = 0; page < DISCOVERY_PAGES_PER_TICK; page++)
        pages[page === 0 ? "" : `page-${page}`] = {
          items: [item(page === 0 ? "large" : `old-${page}`)], nextCursor: `page-${page + 1}`,
        };
      pages[`page-${DISCOVERY_PAGES_PER_TICK}`] = { items: [] };
      const calls: string[] = [];
      const store = { list: async (_prefix: unknown, cursor?: string) => {
        calls.push(cursor ?? "head");
        return pages[cursor ?? ""] ?? { items: [] };
      }, head: async () => undefined } as unknown as Parameters<typeof reconcileRecent>[0]["store"];
      let queries = 0;
      const emptyDb = { query: async <R>() => { queries++; return { rows: [] as R[] }; } };
      const since = new Date("2026-10-28T00:00:00Z"); // an old bound from an earlier busy sweep
      const sweepStartedAt = new Date("2026-11-02T00:00:00Z");
      await storeReconcileCursor(db, "b", { cursor: "main-page", since, lookbackMinutes: 30, keyPrefix: "p/testorg" }, sweepStartedAt);
      const sent: string[] = [];
      const first = await reconcileRecent({ db: emptyDb, store, keyPrefix: "p/testorg", since,
        send: async (body) => { sent.push(body); }, maxPages: DISCOVERY_PAGES_PER_TICK, skipPointerHeads: true });
      expect(first).toMatchObject({ complete: false, nextCursor: "page-32", pages: 32 });
      expect(queries).toBe(DISCOVERY_PAGES_PER_TICK); // one index lookup per page; no pointer HEAD sweep
      await storeDiscoveryCursor(db, "b", { cursor: first.nextCursor!, since, sweepStartedAt,
        lookbackMinutes: 30, keyPrefix: "p/testorg" }, new Date("2026-11-02T00:30:00Z"));
      // The process restarts after a long sweep. A small upload arrives on
      // page two, behind the saved cursor at page 32.
      pages["page-1"] = { items: [item("small", "2026-11-02T00:30:00Z")], nextCursor: "page-2" };
      const progress = await loadDiscoveryCursor(db, "b");
      const resumed = selectPollCursor(await loadReconcileCursor(db, "b"), 30, "p/testorg", true, progress)!;
      expect(pollSince(new Date("2026-11-02T00:31:00Z").getTime(), 30 * 60_000,
        null, resumed, true, progress, 30, "p/testorg")).toEqual(since); // fixed while resuming
      const beforeHeadQueries = queries;
      const head = await reconcileRecent({ db: emptyDb, store, keyPrefix: "p/testorg",
        since: new Date("2026-11-02T00:01:00Z"), send: async (body) => { sent.push(body); },
        maxPages: DISCOVERY_HEAD_PAGES_PER_TICK, skipPointerHeads: true });
      expect(head.nextCursor).toBe("page-2");
      expect(queries - beforeHeadQueries).toBe(1); // listing lookup only; no 5000-pointer HEAD sweep
      const second = await reconcileRecent({ db: emptyDb, store, keyPrefix: "p/testorg", since: resumed.since,
        cursor: resumed.cursor, send: async (body) => { sent.push(body); }, maxPages: DISCOVERY_PAGES_PER_TICK });
      expect(second.complete).toBe(true);
      expect(calls.slice(-3)).toEqual(["head", "page-1", "page-32"]);
      expect(sent.map((body) => pendingKey(body)).filter((manifestKey) => manifestKey === key("small"))).toHaveLength(1);
      const rotated = completedDiscoveryProgress(sweepStartedAt, new Date("2026-11-02T00:31:00Z"),
        30 * 60_000, 30, "p/testorg");
      await storeDiscoveryCursor(db, "b", rotated, new Date("2026-11-02T00:31:00Z"));
      const completed = await loadDiscoveryCursor(db, "b");
      expect(completed).toEqual(rotated);
      expect(completed!.since).toEqual(new Date("2026-11-01T23:55:00Z")); // 35 minutes old, not five days
      expect((await loadReconcileCursor(db, "b"))?.cursor).toBe("main-page");
      // This upload might have appeared behind the cursor during the prior
      // sweep. The rotated bound still covers it on the next head sweep.
      pages[""] = { items: [item("late", "2026-11-02T00:02:00Z")] };
      const thirdSince = pollSince(new Date("2026-11-02T01:02:00Z").getTime(), 30 * 60_000, null, null,
        true, completed, 30, "p/testorg");
      expect(thirdSince).toEqual(rotated.since);
      const third = await reconcileRecent({ db: emptyDb, store, keyPrefix: "p/testorg", since: thirdSince,
        send: async (body) => { sent.push(body); }, maxPages: 1, skipPointerHeads: true });
      expect(third.complete).toBe(true);
      expect(sent.map((body) => pendingKey(body)).at(-1)).toBe(key("late"));
    });
  }, 120_000);
  test("an interrupted listing resumes from its stored cursor without resending", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const key = (session: string) => `p/testorg/v1/ws=w/m=m/h=h/d=2026/11/01/s=${session}/manifest.json`;
      const item = (session: string, etag: string) => ({
        key: key(session),
        size: 1,
        lastModified: new Date("2026-11-02T00:00:00Z"),
        version: { eTag: `"${etag}"` },
        metadata: {},
      });
      const pages: Record<string, { items: unknown[]; nextCursor?: string }> = {
        "": { items: [item("a", "e1"), item("b", "e2")], nextCursor: "c1" },
        c1: { items: [item("c", "e3")] },
      };
      const store = {
        list: async (_prefix: unknown, cursor?: string) => pages[cursor ?? ""] ?? { items: [] },
        head: async (_key: unknown) => undefined,
      } as unknown as Parameters<typeof reconcileRecent>[0]["store"];
      const emptyDb = { query: async <R>() => ({ rows: [] as R[] }) };
      const since = new Date("2026-11-01T00:00:00Z");
      const at = new Date("2026-11-02T01:00:00Z");
      // First link lists one page and stops: cursor persisted, fixed since.
      const sent1: string[] = [];
      const link1 = await reconcileRecent({ db: emptyDb, store, keyPrefix: "p/testorg", send: async (b) => { sent1.push(b); }, since, maxPages: 1 });
      expect(link1.complete).toBe(false);
      expect(link1.nextCursor).toBe("c1");
      expect(sent1).toHaveLength(2);
      await storeReconcileCursor(db, "b", { cursor: link1.nextCursor!, since, lookbackMinutes: 30, keyPrefix: "p/testorg" }, at);
      // Next tick resumes the stored cursor with the same since: only the
      // tail page is listed, and the chain completes.
      const stored = await loadReconcileCursor(db, "b");
      expect(stored).toMatchObject({ cursor: "c1", lookbackMinutes: 30, keyPrefix: "p/testorg" });
      expect(selectResumeCursor(stored, 30, "p/testorg")).not.toBeNull();
      expect(selectResumeCursor(stored, 30, "p/other")).toBeNull();
      const sent2: string[] = [];
      const link2 = await reconcileRecent({
        db: emptyDb, store, keyPrefix: "p/testorg",
        send: async (b) => { sent2.push(b); },
        since: stored!.since, cursor: stored!.cursor,
      });
      expect(link2.complete).toBe(true);
      expect(sent2).toHaveLength(1);
      expect(sent2[0]).toContain(key("c"));
    });
  }, 120_000);
});

describe("unhealthy marker", () => {
  test("a healthy start clears the marker and tolerates a missing file", () => {
    const dir = mkdtempSync(join(tmpdir(), "consumer-unhealthy-"));
    const file = join(dir, "unhealthy");
    writeFileSync(file, "stale\n");
    clearUnhealthyFile(file);
    expect(existsSync(file)).toBe(false);
    clearUnhealthyFile(file); // missing file is not an error
  });
});

describe("pending key", () => {
  test("extracts reconcile keys and revisions", () => {
    expect(pendingKey(`{"reconcile":{"key":"a/b"}}`)).toBe("a/b");
    expect(pendingKey(`{"reconcile":{"key":"a","etag":"e"}}`)).toBe("a");
    expect(pendingKey("not json")).toBeNull();
    expect(pendingKey(`{"Records":[]}`)).toBeNull();
    expect(reconcileMeta(`{"reconcile":{"key":"a","etag":"e","version":"3"}}`)).toEqual({ key: "a", etag: "e", version: "3" });
    expect(reconcileMeta(`{"reconcile":{"key":"a"}}`)).toEqual({ key: "a" });
  });
});

describe("failure counter", () => {
  test("counts consecutive failures and resets on success", () => {
    expect(nextFailureCount(0, false)).toBe(0);
    expect(nextFailureCount(2, false)).toBe(0);
    expect(nextFailureCount(0, true)).toBe(1);
    expect(nextFailureCount(4, true)).toBe(5);
    expect(5 >= MAX_CONSECUTIVE_TICK_FAILURES).toBe(true);
  });
});

describe("bootstrap ordering", () => {
  test("runBootstrap runs owner steps in order", async () => {
    const calls: string[] = [];
    const owner = { query: async () => ({ rows: [] as unknown[] }) };
    const out = await runBootstrap({
      owner,
      lock: async () => {
        calls.push("lock");
      },
      checkOwner: async () => {
        calls.push("owner");
      },
      ensureIndexSchema: async () => {
        calls.push("index");
      },
      ensureProjectionState: async (o) => {
        expect(o).toBe(owner);
        calls.push("state");
      },
      ensureServiceTables: async (o) => {
        expect(o).toBe(owner);
        calls.push("tables");
      },
      ensureRole: async (o) => {
        expect(o).toBe(owner);
        calls.push("role");
      },
      verifyRole: async (o) => {
        expect(o).toBe(owner);
        calls.push("verify");
      },
      generation: "abc",
    });
    expect(calls).toEqual(["owner", "lock", "index", "state", "tables", "role", "verify"]);
    expect(out).toEqual({ generation: "abc" });
  });
  test("runBootstrap refuses a non-owner role", async () => {
    const owner = {
      query: async () => ({ rows: [] as unknown[] }),
    };
    await expect(
      runBootstrap({
        owner,
        lock: async () => {},
        checkOwner: async () => {
          throw Object.assign(new Error("pipeline consumer bootstrap: current role may not create roles or grant"), { code: "42501" });
        },
        ensureIndexSchema: async () => {
          throw new Error("must not run");
        },
        ensureProjectionState: async () => {},
        ensureServiceTables: async () => {},
        ensureRole: async () => {},
        verifyRole: async () => {},
        generation: "abc",
      }),
    ).rejects.toThrow("may not create roles");
  });
});

/**
 * bootstrapCheckOwner on a real catalog. Each scenario gets its own PGlite
 * (SET SESSION AUTHORIZATION works once; RESET is a no-op): the superuser
 * stages the schemas, a non-superuser owner and the consumer role's state,
 * then switches to that owner so current_user is a real non-superuser that
 * owns both schemas, with or without CREATEROLE.
 */
describe("bootstrapCheckOwner (PGlite, real catalog)", () => {
  const CLAIM = `ALTER ROLE search_consumer_runtime SET statement_timeout = '60s'`;
  async function asOwner(
    stage: string,
    opts: { createRole?: boolean; ownsSchemas?: boolean } = {},
  ): Promise<{ code?: string; message?: string } | null> {
    const pg = new PGlite();
    try {
      await pg.exec(`CREATE SCHEMA sessions; CREATE SCHEMA search_index;
        CREATE ROLE check_owner LOGIN NOSUPERUSER ${opts.createRole ? "CREATEROLE" : "NOCREATEROLE"};`);
      if (opts.ownsSchemas !== false)
        await pg.exec(`ALTER SCHEMA sessions OWNER TO check_owner; ALTER SCHEMA search_index OWNER TO check_owner;`);
      if (stage) await pg.exec(stage);
      await pg.exec(`SET SESSION AUTHORIZATION check_owner`);
      const who = await pg.query<{ u: string; cr: boolean; su: boolean }>(
        `SELECT current_user AS u, rolcreaterole AS cr, rolsuper AS su FROM pg_roles WHERE rolname = current_user`,
      );
      expect(who.rows[0]).toEqual({ u: "check_owner", cr: opts.createRole === true, su: false });
      try {
        await bootstrapCheckOwner(asDb(pg));
        return null;
      } catch (error) {
        return error as { code?: string; message?: string };
      }
    } finally {
      await pg.close();
    }
  }
  const CONVERGED = `CREATE ROLE search_consumer_runtime LOGIN NOINHERIT; ${CLAIM}`;

  test("a converged role passes on schema ownership alone, without CREATEROLE", async () => {
    expect(await asOwner(CONVERGED)).toBeNull();
  }, 60_000);

  test("a role that must still be created or promoted demands CREATEROLE", async () => {
    const refused = (error: { code?: string; message?: string } | null) => {
      expect(error?.code).toBe("42501");
      expect(error?.message).toContain("may not create roles");
    };
    // Absent: the role SQL would CREATE ROLE.
    refused(await asOwner(""));
    // The migrate-provisioned bare NOLOGIN role: the role SQL would promote it.
    refused(await asOwner(`CREATE ROLE search_consumer_runtime NOLOGIN NOINHERIT`));
    // LOGIN without the claim marker, or INHERIT: not converged.
    refused(await asOwner(`CREATE ROLE search_consumer_runtime LOGIN NOINHERIT`));
    refused(await asOwner(`CREATE ROLE search_consumer_runtime LOGIN INHERIT; ${CLAIM}`));
    // A different timeout value is not the claim.
    refused(await asOwner(`CREATE ROLE search_consumer_runtime LOGIN NOINHERIT; ALTER ROLE search_consumer_runtime SET statement_timeout = '5s'`));
    // Extra settings beside the claim, global or per-database.
    refused(await asOwner(`${CONVERGED}; ALTER ROLE search_consumer_runtime SET search_path = attacker`));
    refused(await asOwner(`${CONVERGED}; DO $x$ BEGIN EXECUTE format('ALTER ROLE search_consumer_runtime IN DATABASE %I SET search_path = attacker', current_database()); END $x$`));
  }, 240_000);

  test("CREATEROLE still admits creation, and ownership is still required when converged", async () => {
    expect(await asOwner("", { createRole: true })).toBeNull();
    const notOwner = await asOwner(CONVERGED, { ownsSchemas: false });
    expect(notOwner?.code).toBe("42501");
    expect(notOwner?.message).toContain("does not own the sessions/search_index schemas");
  }, 60_000);
});

/**
 * Every Supabase and HoopDb migration, like pointer-race.test.ts: the role
 * files grant against the real catalog (policies, triggers, SECURITY DEFINER
 * functions), so a hand-made minimal schema hides exactly the drift verify
 * must catch.
 */
const repoRoot = join(import.meta.dir, "../../..");
async function migratedPg(): Promise<PGlite> {
  const pg = new PGlite({ extensions: { btree_gin, pg_trgm } });
  const read = (p: string) => readFileSync(join(repoRoot, p), "utf8");
  await pg.exec(read("supabase/tests/supabase_shim.sql"));
  for (const f of SESSION_BOOTSTRAP_FILES)
    await pg.exec(read(f));
  for (const f of readdirSync(join(repoRoot, "supabase/migrations")).sort())
    await pg.exec(read(`supabase/migrations/${f}`));
  for (const f of readdirSync(join(repoRoot, "src/hoopdb/migrations")).filter((x) => x.endsWith(".sql")).sort())
    await pg.exec(read(`src/hoopdb/migrations/${f}`));
  return pg;
}

async function withMigrated(work: (pg: PGlite, db: SqlExecutor) => Promise<void>): Promise<void> {
  const pg = await migratedPg();
  try {
    await work(pg, asDb(pg));
  } finally {
    await pg.close();
  }
}

/** The real search-index tables the bootstrap's ensureIndexSchema creates. */
async function ensureIndexSchema(db: SqlExecutor): Promise<void> {
  const binding = composeSearchService(
    writerComposition("test-backend", 0),
    { env: { SEARCH_INDEX_BACKEND: "postgres" }, sql: writerTransactionSql(db).sql, secrets: {} },
    "writer",
  );
  await binding.index.ensureSchema();
}

describe("service tables and pending durability (PGlite, real migrations)", () => {
  test("an upload after the first listing is indexed by the second poll while the large scope is unfinished", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      let clock = new Date("2026-11-01T12:00:00Z").getTime();
      const big = `{"reconcile":{"key":"big","etag":"e1"}}`;
      const small = `{"reconcile":{"key":"small","etag":"e1"}}`;
      let releaseBig!: () => void;
      const bigGate = new Promise<void>((resolve) => { releaseBig = resolve; });
      let bigStarted!: () => void;
      const started = new Promise<void>((resolve) => { bigStarted = resolve; });
      let smallIndexed!: () => void;
      const searchable = new Promise<void>((resolve) => { smallIndexed = resolve; });
      const inFlight = new Set<string>();
      const indexed: string[] = [];
      const listings: string[][] = [];
      let listed = [big];
      let polls = 0;
      const poller = createConsumerPoller(5 * 60_000, async () => {
        polls++;
        const owned = new Set<string>();
        try {
          const due = await loadPendingDue(db, "b", 10, new Date(clock));
          const summary = await runConsumerTick({
            pending: [], requeued: [], now: () => clock,
            reconcile: async (send) => {
              listings.push([...listed]);
              for (const row of due) await send(JSON.stringify({ reconcile: { key: row.manifestKey, etag: row.manifestEtag } }));
              for (const body of listed) await send(body);
              return { enqueued: due.length + listed.length, complete: true };
            },
            checkFreshness: async () => ({ stale: 0, tombstoned: 0, overflow: false }),
            dedupe: async (bodies) => bodies.filter((body) => !inFlight.has(pendingKey(body)!)),
            consume: async (records) => {
              const metas = records.map((r) => reconcileMeta(r.body)!);
              await reservePending(db, "b", metas, new Date(clock));
              for (const meta of metas) { inFlight.add(meta.key); owned.add(meta.key); }
              for (const meta of metas) {
                if (meta.key === "big") { bigStarted(); await bigGate; }
                indexed.push(meta.key);
                if (meta.key === "small") smallIndexed();
              }
              return { batchItemFailures: [] };
            },
          }, new Date(clock - 30 * 60_000));
          await deletePending(db, "b", summary.consumedKeys);
        } finally {
          for (const key of owned) inFlight.delete(key);
        }
      }, () => clock);
      poller.poll();
      await started;
      expect(listings).toEqual([[big]]);
      expect((await loadPendingMap(db, "b", ["big"])).get("big")).toMatchObject({ attempts: 0, dead: false, etag: "e1" });
      // A new upload arrives while the 100k+ event scope is still reading.
      const arrivedAt = clock;
      listed = [big, small];
      clock += 60_000;
      poller.poll();
      await searchable;
      expect(clock - arrivedAt).toBe(60_000);
      expect(polls).toBe(2);
      expect(listings).toEqual([[big], [big, small]]);
      expect(indexed).toEqual(["small"]);
      expect((await loadPendingMap(db, "b", ["big", "small"])).has("big")).toBe(true);
      expect((await loadPendingMap(db, "b", ["small"])).has("small")).toBe(false);
      releaseBig();
      for (let i = 0; i < 20 && poller.active(); i++) await new Promise((resolve) => setTimeout(resolve, 0));
      expect(indexed).toEqual(["small", "big"]);
      expect(indexed.filter((key) => key === "big")).toHaveLength(1);
      expect(indexed.filter((key) => key === "small")).toHaveLength(1);
      expect(await loadPendingDue(db, "b", 10, new Date(clock + 120_000))).toEqual([]);
    });
  }, 120_000);

  test("reservation preserves same-revision attempts and durably revives a changed source", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const at = new Date("2026-11-01T12:00:00Z");
      await storePending(db, "b", [{ manifestKey: "large", manifestEtag: "old", attempts: 4,
        nextAt: at, lastErrorCode: "consume_failed", dead: false }], at);
      await storeReconcileCursor(db, "b", { cursor: "page-2", since: at, lookbackMinutes: 30, keyPrefix: "p" }, at);
      await reservePending(db, "b", [{ key: "large", etag: "old" }], at);
      expect((await loadPendingMap(db, "b", ["large"])).get("large")).toMatchObject({ attempts: 4, etag: "old" });
      await reservePending(db, "b", [{ key: "large", etag: "new" }], at);
      expect((await loadPendingMap(db, "b", ["large"])).get("large")).toMatchObject({ attempts: 0, etag: "new", dead: false });
      expect(await loadPendingDue(db, "b", 10, new Date(at.getTime() + 60_000))).toEqual([]);
      expect((await loadPendingDue(db, "b", 10, new Date(at.getTime() + 120_000))).map((r) => r.manifestKey)).toEqual(["large"]);
      expect(await loadReconcileCursor(db, "b")).toMatchObject({ cursor: "page-2", keyPrefix: "p" });
      await storePending(db, "b", [{ manifestKey: "dead", manifestEtag: "old", attempts: MAX_ATTEMPTS + 1,
        nextAt: at, lastErrorCode: "consume_failed", dead: true }], at);
      await reservePending(db, "b", [{ key: "dead", etag: "new" }], at);
      expect((await loadPendingMap(db, "b", ["dead"])).get("dead")).toMatchObject({ attempts: 0, etag: "new", dead: false });
      expect(new Set((await loadPendingDue(db, "b", 10, new Date(at.getTime() + 120_000))).map((r) => r.manifestKey))).toEqual(new Set(["large", "dead"]));
    });
  }, 120_000);

  test("restart after reservation resumes pending and cursor, consuming only the newest revision once", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      const at = new Date("2026-11-01T12:00:00Z");
      const since = new Date("2026-11-01T11:30:00Z");
      await storeReconcileCursor(db, "b", { cursor: "page-2", since, lookbackMinutes: 30, keyPrefix: "p" }, at);
      await storePending(db, "b", [{ manifestKey: "large", manifestEtag: "e1", attempts: 3,
        nextAt: at, lastErrorCode: "consume_failed", dead: false }], at);
      await reservePending(db, "b", [{ key: "large", etag: "e1" }], at);
      // The process exits here: only the database survives. The next process
      // resumes the fixed listing chain and the reserved retry after 2 min.
      const restartedAt = new Date(at.getTime() + 120_000);
      const cursor = selectPollCursor(await loadReconcileCursor(db, "b"), 30, "p", false);
      expect(cursor).toMatchObject({ cursor: "page-2", since });
      const due = await loadPendingDue(db, "b", 10, restartedAt);
      expect(due.map((row) => row.manifestKey)).toEqual(["large"]);
      expect(due[0]).toMatchObject({ attempts: 3, manifestEtag: "e1" });
      const consumed: string[] = [];
      const summary = await runConsumerTick({
        pending: [], requeued: [],
        reconcile: async (send, fixedSince) => {
          expect(fixedSince).toEqual(since);
          for (const row of due) await send(JSON.stringify({ reconcile: { key: row.manifestKey, etag: row.manifestEtag } }));
          // The resumed listing has a newer revision of the same scope plus
          // another session. The due retry must not cause a duplicate pass.
          await send(`{"reconcile":{"key":"large","etag":"e2"}}`);
          await send(`{"reconcile":{"key":"small","etag":"s1"}}`);
          return { enqueued: 3, complete: true };
        },
        checkFreshness: async () => ({ stale: 0, tombstoned: 0, overflow: false }),
        consume: async (records) => {
          consumed.push(...records.map((r) => r.body));
          return { batchItemFailures: [] };
        },
      }, cursor!.since);
      expect(summary.complete).toBe(true);
      expect(consumed).toEqual([
        `{"reconcile":{"key":"large","etag":"e2"}}`,
        `{"reconcile":{"key":"small","etag":"s1"}}`,
      ]);
      await deletePending(db, "b", summary.consumedKeys);
      await storeReconcileCursor(db, "b", null, restartedAt);
      expect(await loadPendingDue(db, "b", 10, restartedAt)).toEqual([]);
      expect(await loadReconcileCursor(db, "b")).toBeNull();
    });
  }, 120_000);
  test("ensureServiceTables installs the writer tables idempotently", async () => {
    await withMigrated(async (pg, db) => {
      await ensureServiceTables(db);
      await ensureServiceTables(db);
      const pk = await pg.query(
        `SELECT kcu.column_name FROM information_schema.table_constraints tc
         JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name
         WHERE tc.table_schema='sessions' AND tc.table_name='search_consumer_pending' AND tc.constraint_type='PRIMARY KEY'
         ORDER BY kcu.ordinal_position`,
      );
      expect(pk.rows.map((r: { column_name: string }) => r.column_name)).toEqual(["backend_id", "manifest_key"]);
      // An already bootstrapped deployment gains the discovery columns on rerun.
      await db.query("ALTER TABLE sessions.search_consumer_progress DROP COLUMN discovery_cursor");
      await ensureServiceTables(db);
      const columns = await pg.query<{ column_name: string }>(
        `SELECT column_name FROM information_schema.columns
         WHERE table_schema='sessions' AND table_name='search_consumer_progress'
           AND column_name LIKE 'discovery_%' ORDER BY column_name`,
      );
      expect(columns.rows.map((r) => r.column_name)).toEqual([
        "discovery_cursor", "discovery_key_prefix", "discovery_since", "discovery_sweep_started_at",
        "discovery_updated_at", "discovery_window_minutes",
      ]);
    });
  }, 120_000);

  test("pending rows round-trip due ordering and dead-lettering on the real table", async () => {
    await withMigrated(async (pg, db) => {
      await ensureServiceTables(db);
      const at = new Date("2026-11-01T12:00:00Z");
      await storePending(db, "b", [
        { manifestKey: "k-future", attempts: 1, nextAt: new Date(at.getTime() + 60_000), lastErrorCode: "x", dead: false },
        { manifestKey: "k-due", attempts: 2, nextAt: new Date(at.getTime() - 1000), lastErrorCode: "boom", dead: false },
        { manifestKey: "k-dead", attempts: MAX_ATTEMPTS + 1, nextAt: new Date(at.getTime() - 1000), lastErrorCode: "boom", dead: true },
      ], at);
      let due = await loadPendingDue(db, "b", 10, at);
      expect(due.map((r) => r.manifestKey)).toEqual(["k-due"]);
      expect(due[0]).toMatchObject({ attempts: 2, lastErrorCode: "boom" });
      await deletePending(db, "b", ["k-due"]);
      due = await loadPendingDue(db, "b", 10, at);
      expect(due).toEqual([]);
      const dead = await pg.query(`SELECT dead FROM sessions.search_consumer_pending WHERE manifest_key='k-dead'`);
      expect((dead.rows[0] as { dead: boolean }).dead).toBe(true);
    });
  }, 30_000);

  test("success clears a dead row and a new etag revives it", async () => {
    await withMigrated(async (pg, db) => {
      await ensureServiceTables(db);
      const at = new Date("2026-11-01T12:00:00Z");
      await storePending(db, "b", [
        { manifestKey: "k-old", attempts: 25, nextAt: new Date(at.getTime() - 1000), lastErrorCode: "boom", dead: true },
      ], at);
      // Same etag: still dead, not due.
      let known = await loadPendingMap(db, "b", ["k-old"]);
      expect(known.get("k-old")).toMatchObject({ dead: true, attempts: 25 });
      expect(await loadPendingDue(db, "b", 10, at)).toEqual([]);
      // New etag: revive as a fresh cycle and store it.
      await storePending(db, "b", [
        { manifestKey: "k-old", manifestEtag: "etag2", attempts: 1, nextAt: new Date(at.getTime() + 30_000), lastErrorCode: "boom", dead: false },
      ], at);
      known = await loadPendingMap(db, "b", ["k-old"]);
      expect(known.get("k-old")).toMatchObject({ dead: false, attempts: 1 });
      // Success deletes the row outright, dead or not.
      await deletePending(db, "b", ["k-old"]);
      known = await loadPendingMap(db, "b", ["k-old"]);
      expect(known.has("k-old")).toBe(false);
    });
  }, 30_000);

  test("high-water mark round-trips", async () => {
    await withMigrated(async (_pg, db) => {
      await ensureServiceTables(db);
      expect(await loadHighWaterMark(db, "b")).toBeNull();
      const at = new Date("2026-11-01T12:00:00Z");
      await storeHighWaterMark(db, "b", at);
      expect(await loadHighWaterMark(db, "b")).toEqual(at);
    });
  }, 30_000);

  test("service-table gate fails closed when the bootstrap never ran", async () => {
    await withMigrated(async (_pg, db) => {
      await expect(assertServiceSchema(db)).rejects.toThrow("session-pipeline-consumer-bootstrap");
      await ensureServiceTables(db);
      await expect(assertServiceSchema(db)).resolves.toBeUndefined();
      await db.query("ALTER TABLE sessions.search_consumer_progress DROP COLUMN discovery_cursor");
      await expect(assertServiceSchema(db)).rejects.toThrow("discovery columns are missing");
      await ensureServiceTables(db);
      await expect(assertServiceSchema(db)).resolves.toBeUndefined();
      // A dropped table fails the gate again by name: the gate checks the
      // real catalog, never a hand-written shadow.
      await db.query(`DROP TABLE sessions.search_consumer_progress`);
      await expect(assertServiceSchema(db)).rejects.toThrow("search_consumer_progress");
    });
  }, 120_000);

  test("attempt scoring never revives on etag-less bodies and dead-letters poison", async () => {
    // Genuine new revision: fresh cycle.
    expect(scoreFailedAttempt({ attempts: 24, etag: "e1", version: null }, { etag: "e2" })).toEqual({ attempts: 1, dead: false });
    // Same revision: keep counting.
    expect(scoreFailedAttempt({ attempts: 3, etag: "e1", version: null }, { etag: "e1" })).toEqual({ attempts: 4, dead: false });
    // Etag-less failure on a dead row: no resurrection, still dead.
    expect(scoreFailedAttempt({ attempts: 25, etag: "e1", version: null }, {})).toEqual({ attempts: 26, dead: true });
    // First failure with no previous row.
    expect(scoreFailedAttempt(undefined, {})).toEqual({ attempts: 1, dead: false });
    // Busy requeue counts: a perpetually busy key dead-letters.
    expect(scoreRequeuedAttempt(undefined, undefined)).toEqual({ attempts: 1, dead: false });
    expect(scoreRequeuedAttempt({ attempts: 23, dead: false, etag: null, version: null }, undefined)).toEqual({ attempts: 24, dead: false });
    expect(scoreRequeuedAttempt({ attempts: 24, dead: false, etag: null, version: null }, undefined)).toEqual({ attempts: 25, dead: true });
    // Carried revision on a dead row revives; etag-less never does.
    expect(scoreRequeuedAttempt({ attempts: 25, dead: true, etag: "e1", version: null }, { etag: "e2" })).toEqual({ attempts: 0, dead: false });
    expect(scoreRequeuedAttempt({ attempts: 25, dead: true, etag: "e1", version: null }, undefined)).toEqual({ attempts: 26, dead: true });
  });
});

describe("writer role SQL (PGlite, real files, real migrations)", () => {
  const ROLE_SQL = fileURLToPath(new URL("../../../supabase/bootstrap/session_consumer_role.sql", import.meta.url));
  const VERIFY_SQL = fileURLToPath(new URL("../../../supabase/bootstrap/session_consumer_role_verify.sql", import.meta.url));

  async function installed(): Promise<{ pg: PGlite; db: SqlExecutor }> {
    const pg = await migratedPg();
    const db = asDb(pg);
    // The ledger and marker are created by the migrator at runtime, not by
    // migrations; the bootstrap contract runs after migrate, so the test
    // creates the same shape the migrator does.
    await pg.exec(`CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text NOT NULL);
      CREATE TABLE IF NOT EXISTS sessions.__96bulls_role_validation(name text PRIMARY KEY, generation text, status text, updated_at timestamptz DEFAULT now());`);
    // Mirror the migrator hardening (migrate.ts hardenAndCheck): PUBLIC
    // EXECUTE on sessions functions is revoked before this bootstrap ever
    // runs, so verify sees the production shape, not raw DDL defaults.
    await pg.exec(`REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA sessions FROM PUBLIC`);
    const state = postgresSearchState({ backendId: "test-backend", fromMs: 0 });
    await state.ensureSchema(db);
    await ensureServiceTables(db);
    await ensureIndexSchema(db);
    return { pg, db };
  }

  test("role install + verify pass end to end", async () => {
    const { pg } = await installed();
    try {
      const roleSql = readFileSync(ROLE_SQL, "utf8");
      const verifySql = readFileSync(VERIFY_SQL, "utf8");
      expect(stripPsqlMeta(roleSql)).not.toMatch(/^\\s*\\\\/m);
      // The bootstrap files hold no transaction of their own: any of these
      // would end serve()'s outer transaction early and split the atomic run.
      // A BEGIN...EXCEPTION...END sub-block is not one: it is savepoint-scoped
      // and stays atomic inside the outer transaction, so strip those before
      // asserting no top-level transaction control.
      const noSubBlocks = (sql: string) =>
        sql.replace(/BEGIN(?:(?!BEGIN|END;).)*?EXCEPTION(?:(?!BEGIN).)*?END;/gis, "");
      expect(noSubBlocks(roleSql)).not.toMatch(/^\s*(BEGIN|START\s+TRANSACTION|SAVEPOINT|COMMIT|END|ROLLBACK)\s*;/mi);
      expect(stripPsqlMeta(readFileSync(VERIFY_SQL, "utf8"))).not.toMatch(/^\s*(BEGIN|START\s+TRANSACTION|SAVEPOINT|COMMIT|END|ROLLBACK)\s*;/mi);
      // PGlite runs scripts via exec; the bootstrap sends the same stripped text in one query.
      await pg.exec(stripPsqlMeta(roleSql));
      await pg.exec(stripPsqlMeta(verifySql)); // throws on any drift; NOTICE on pass
      const role = await pg.query(`SELECT rolcanlogin FROM pg_roles WHERE rolname='search_consumer_runtime'`);
      expect(role.rows[0]).toMatchObject({ rolcanlogin: true });
      // The writer sees through its own RLS policy on the migrated schema.
      await pg.query(`SET ROLE search_consumer_runtime`);
      const seen = await pg.query(`SELECT count(*)::int AS n FROM sessions.session_index`);
      await pg.query(`RESET ROLE`);
      expect(seen.rows[0]).toMatchObject({ n: 0 });
      // No password assertion: the password is set separately by the operator,
      // and PGlite stores an 8-char placeholder for every role regardless.
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("live sessions-function gate: passes as the consumer login after every migration and the role SQL; the writer exemption is the consumer's only", async () => {
    const { pg } = await installed();
    // The gate as `role` (SET ROLE, as runWorker's readiness check sees current_user): null on pass, else code + message.
    const gate = async (role: string) => {
      await pg.exec(`SET ROLE ${role}`);
      try {
        await pg.exec(SESSIONS_FUNCTION_GATE_SQL);
        return null;
      } catch (error) {
        const e = error as { code?: string; message?: string };
        return { code: e.code, message: e.message ?? "" };
      } finally {
        await pg.exec(`RESET ROLE`);
      }
    };
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      await pg.exec(stripPsqlMeta(readFileSync(VERIFY_SQL, "utf8")));
      expect(CONSUMER_RUNTIME_FUNCTIONS_ROLE).toBe(CONSUMER_RUNTIME_ROLE);
      // The consumer really holds EXECUTE on all four writers (the 045040 grants), and the gate passes.
      for (const fn of CONSUMER_RUNTIME_FUNCTIONS) {
        const r = await pg.query<{ ok: boolean }>(`SELECT has_function_privilege('search_consumer_runtime', $1::regprocedure, 'EXECUTE') AS ok`, [fn]);
        expect(r.rows[0]?.ok, fn).toBe(true);
      }
      expect(await gate("search_consumer_runtime")).toBeNull();
      // A different login granted one writer directly is still refused (55000) and named.
      await pg.exec(`CREATE ROLE gate_probe_direct NOLOGIN; GRANT USAGE ON SCHEMA sessions TO gate_probe_direct;
        GRANT EXECUTE ON FUNCTION sessions.output_facts_state(text,text,text,text[],text) TO gate_probe_direct`);
      const direct = await gate("gate_probe_direct");
      expect(direct?.code).toBe("55000");
      expect(direct?.message).toContain("sessions.output_facts_state(");
      // So is a role that inherits the consumer's grants through membership: the exemption is keyed
      // on current_user, not on the privilege.
      await pg.exec(`CREATE ROLE gate_probe_member NOLOGIN; GRANT search_consumer_runtime TO gate_probe_member`);
      const member = await gate("gate_probe_member");
      expect(member?.code).toBe("55000");
      for (const fn of ["output_facts_erase", "output_facts_reconcile", "output_facts_record_state", "output_facts_state"])
        expect(member?.message).toContain(`sessions.${fn}(`);
      // PUBLIC EXECUTE on a writer is refused even for the consumer itself.
      await pg.exec(`GRANT EXECUTE ON FUNCTION sessions.output_facts_erase(text,text,text,text[]) TO PUBLIC`);
      const pub = await gate("search_consumer_runtime");
      expect(pub?.code).toBe("55000");
      expect(pub?.message).toContain("sessions.output_facts_erase(");
      await pg.exec(`REVOKE EXECUTE ON FUNCTION sessions.output_facts_erase(text,text,text,text[]) FROM PUBLIC`);
      expect(await gate("search_consumer_runtime")).toBeNull();
      // Any other sessions function granted to the consumer outside both lists is still refused.
      const other = (
        await pg.query<{ fn: string }>(
          `SELECT p.oid::regprocedure::text AS fn FROM pg_proc p
            WHERE p.pronamespace = 'sessions'::regnamespace AND p.prokind = 'f'
              AND NOT has_function_privilege('search_consumer_runtime', p.oid, 'EXECUTE')
            ORDER BY 1`,
        )
      ).rows.map((r) => r.fn).find(
        (fn) => !(RUNTIME_APPLICATION_FUNCTIONS as readonly string[]).includes(fn) && !(CONSUMER_RUNTIME_FUNCTIONS as readonly string[]).includes(fn),
      )!;
      expect(other).toBeDefined();
      await pg.query(`GRANT EXECUTE ON FUNCTION ${other} TO search_consumer_runtime`);
      const extra = await gate("search_consumer_runtime");
      expect(extra?.code).toBe("55000");
      expect(extra?.message).toContain(other);
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("verify pins the exact setting set: extra global or per-database settings refuse", async () => {
    const { pg } = await installed();
    try {
      const roleSql = readFileSync(ROLE_SQL, "utf8");
      const verifySql = readFileSync(VERIFY_SQL, "utf8");
      await pg.exec(stripPsqlMeta(roleSql));
      await pg.exec(stripPsqlMeta(verifySql)); // exact marker set passes
      const dbName = (await pg.query<{ db: string }>(`SELECT current_database() AS db`)).rows[0].db;
      // An extra global setting beside the marker refuses ...
      await pg.exec(`ALTER ROLE search_consumer_runtime SET search_path = attacker, pg_catalog`);
      let code: string | undefined;
      try {
        await pg.exec(stripPsqlMeta(verifySql));
      } catch (error) {
        code = (error as { code?: string })?.code;
      }
      expect(code).toBe("55000");
      await pg.exec(`ALTER ROLE search_consumer_runtime RESET search_path`);
      await pg.exec(stripPsqlMeta(verifySql)); // ... and passes again once reset
      // ... as does a per-database setting the global pin would otherwise miss.
      await pg.exec(`ALTER ROLE search_consumer_runtime IN DATABASE "${dbName}" SET search_path = attacker`);
      let dbCode: string | undefined;
      try {
        await pg.exec(stripPsqlMeta(verifySql));
      } catch (error) {
        dbCode = (error as { code?: string })?.code;
      }
      expect(dbCode).toBe("55000");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("the role SQL issues no top-level ALTER ROLE: the claim ALTERs sit in a conditional DO block", () => {
    const roleSql = stripPsqlMeta(readFileSync(ROLE_SQL, "utf8"));
    // No ALTER ROLE starts a line at the top level (statements in DO bodies are indented) ...
    expect(roleSql).not.toMatch(/^ALTER\s+ROLE\b/im);
    // ... and none is left once every DO block is removed.
    const topLevel = roleSql.replace(/DO\s+\$(\w*)\$[\s\S]*?\$\1\$\s*;/g, "");
    expect(topLevel).not.toMatch(/ALTER\s+ROLE/i);
    expect(roleSql).toContain("ALTER ROLE search_consumer_runtime LOGIN NOINHERIT;");
    expect(roleSql).toContain("ALTER ROLE search_consumer_runtime SET statement_timeout = '60s';");
  });

  test("a converged rerun of the role SQL succeeds and leaves the role and its single claim row unchanged", async () => {
    const { pg } = await installed();
    try {
      const roleSql = stripPsqlMeta(readFileSync(ROLE_SQL, "utf8"));
      const verifySql = stripPsqlMeta(readFileSync(VERIFY_SQL, "utf8"));
      const shape = async () =>
        (await pg.query(
          `SELECT r.rolcanlogin, r.rolinherit, r.rolcreaterole, r.rolsuper,
                  (SELECT json_agg(json_build_object('db', s.setdatabase::int, 'config', s.setconfig))
                     FROM pg_db_role_setting s WHERE s.setrole = r.oid) AS settings
             FROM pg_roles r WHERE r.rolname = 'search_consumer_runtime'`,
        )).rows[0];
      // The fixture starts from the migrate-provisioned bare NOLOGIN role:
      // the first run promotes it (the ALTERs run exactly as before).
      expect(await shape()).toMatchObject({ rolcanlogin: false, settings: null });
      await pg.exec(roleSql);
      const claimed = await shape();
      expect(claimed).toEqual({
        rolcanlogin: true,
        rolinherit: false,
        rolcreaterole: false,
        rolsuper: false,
        settings: [{ db: 0, config: ["statement_timeout=60s"] }],
      });
      await pg.exec(verifySql);
      // The rerun converges: no error, same attributes, the one claim row.
      await pg.exec(roleSql);
      expect(await shape()).toEqual(claimed);
      await pg.exec(verifySql);
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("a converged rerun needs no CREATEROLE: an owner-equivalent identity without it reruns the role SQL", async () => {
    const { pg } = await installed();
    try {
      const roleSql = stripPsqlMeta(readFileSync(ROLE_SQL, "utf8"));
      const verifySql = stripPsqlMeta(readFileSync(VERIFY_SQL, "utf8"));
      // First bootstrap with full authority (PGlite's superuser).
      await pg.exec(roleSql);
      await pg.exec(verifySql);
      // Every object here is owned by the superuser, so a non-superuser
      // NOCREATEROLE member inheriting it holds exactly the owner's object
      // rights (grant, revoke, policies) but no role authority: the shape of
      // an owner that dropped its temporary CREATEROLE after the first run.
      await pg.exec(`CREATE ROLE rerun_owner LOGIN NOSUPERUSER NOCREATEROLE INHERIT; GRANT ${(await pg.query<{ u: string }>("SELECT current_user AS u")).rows[0].u} TO rerun_owner`);
      await pg.exec(`SET SESSION AUTHORIZATION rerun_owner`);
      const who = await pg.query<{ cr: boolean; su: boolean }>(
        `SELECT rolcreaterole AS cr, rolsuper AS su FROM pg_roles WHERE rolname = current_user`,
      );
      expect(who.rows[0]).toEqual({ cr: false, su: false });
      // Negative control: this identity really cannot alter the role, so the
      // previous unconditional ALTER ROLE would have failed the rerun 42501.
      let control: string | undefined;
      try {
        await pg.exec(`ALTER ROLE search_consumer_runtime SET statement_timeout = '60s'`);
      } catch (error) {
        control = (error as { code?: string })?.code;
      }
      expect(control).toBe("42501");
      // The rerun itself converges. Verify is not rerun under this staging:
      // it pins the writer tables' owner to current_user, which a member of
      // the owner is not. The real-owner rerun plus verify without
      // CREATEROLE is session-consumer-writer.postgres.test.ts's case.
      await pg.exec(roleSql);
      const role = await pg.query(
        `SELECT r.rolcanlogin, r.rolinherit,
                (SELECT count(*)::int FROM pg_db_role_setting s WHERE s.setrole = r.oid) AS n
           FROM pg_roles r WHERE r.rolname = 'search_consumer_runtime'`,
      );
      expect(role.rows[0]).toEqual({ rolcanlogin: true, rolinherit: false, n: 1 });
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("search writes without tenant GUCs are refused; with GUCs they land", async () => {
    const { pg } = await installed();
    try {
      const roleSql = readFileSync(ROLE_SQL, "utf8");
      const verifySql = readFileSync(VERIFY_SQL, "utf8");
      await pg.exec(stripPsqlMeta(roleSql));
      await pg.exec(stripPsqlMeta(verifySql));
      // No writer policy exists on the search tables: the writer sees and
      // writes projection_state only through the tenant_only policy, so an
      // unbound write fails instead of landing cross-tenant.
      await pg.exec(`SET ROLE search_consumer_runtime`);
      const write = `INSERT INTO search_index.projection_state(backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,revision,row_count,complete,updated_at)
        VALUES('test-backend','o2','w','h','s','s',3,0,1,0,false,now())`;
      let code: string | undefined;
      try {
        await pg.exec(write);
      } catch (error) {
        code = (error as { code?: string })?.code;
      }
      expect(code).toBe("42501");
      // The same write with the tenant's GUCs bound lands (one
      // transaction: the settings are transaction-local).
      await pg.exec(`BEGIN; SELECT set_config('bulls96_read.org_id','o2',true),set_config('bulls96_read.workspace_id','w',true); ${write}; COMMIT`);
      // Count back as the owner (RLS-blind): the GUC-less writer connection
      // cannot see the row it just wrote, which is the tenant gate working.
      await pg.exec(`RESET ROLE`);
      const seen = await pg.query(`SELECT count(*)::int AS n FROM search_index.projection_state WHERE org_id='o2'`);
      expect(seen.rows[0]).toMatchObject({ n: 1 });
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("login refusal taxonomy names the property, never a value", () => {
    expect(consumerLoginRefusalMessage("login_unreadable")).toBe("pipeline consumer: cannot determine session_user");
    expect(consumerLoginRefusalMessage("session_user")).toContain("session_user");
    expect(consumerLoginRefusalMessage("current_user")).toContain("current_user");
    expect(consumerLoginRefusalMessage("set_role")).toBe("pipeline consumer: refusing to run with SET ROLE active");
    expect(consumerLoginRefusalMessage("backend_user")).toBe(
      "pipeline consumer: refusing to run with a foreign authenticated backend identity",
    );
    expect(consumerLoginRefusalMessage("system_user")).toBe(
      "pipeline consumer: refusing to run without a password-authenticated identity",
    );
    for (const message of [
      consumerLoginRefusalMessage("session_user"),
      consumerLoginRefusalMessage("current_user"),
      consumerLoginRefusalMessage("set_role"),
      consumerLoginRefusalMessage("backend_user"),
      consumerLoginRefusalMessage("system_user"),
    ]) {
      // Static strings plus the public role constant: no URL, secret or
      // credential value can appear in a refusal.
      expect(message).not.toMatch(/:\/\//);
      expect(message).not.toMatch(/secret|credential|private key/i);
    }
  });

  // PGlite's RESET SESSION AUTHORIZATION is a no-op (probed: the session
  // identity stays rewritten), so each identity scenario gets its own
  // database instead of reusing one connection across SET/RESET pairs.
  test("a genuine writer login passes admission", async () => {
    const { pg } = await installed();
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      // SET SESSION AUTHORIZATION rewrites the session identity the way a
      // real login does, including session_user. The labelled seam answers
      // the two auth-identity signals PGlite leaves NULL; everything else
      // runs against the real catalog.
      await pg.exec(`SET SESSION AUTHORIZATION search_consumer_runtime`);
      await assertRuntimeIdentity(asIdentityDb(pg));
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("startup refuses SET ROLE even when both names match the writer", async () => {
    const { pg } = await installed();
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      await pg.exec(`SET SESSION AUTHORIZATION search_consumer_runtime`);
      // Both names match, but role_setting names the writer: the shared
      // login assertion refuses before any backend-identity signal matters,
      // so no seam is needed.
      await pg.exec(`SET ROLE search_consumer_runtime`);
      await expect(assertRuntimeIdentity(asDb(pg))).rejects.toThrow("SET ROLE active");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("startup refuses a foreign backend identity behind a genuine session", async () => {
    const { pg } = await installed();
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      await pg.exec(`SET SESSION AUTHORIZATION search_consumer_runtime`);
      // A superuser's SET SESSION AUTHORIZATION spoof leaves session_user
      // and current_user genuine while the backend authenticated as someone
      // else: the seam simulates that backend signal here (real-Postgres
      // coverage lives in session-consumer-writer.postgres.test.ts).
      const spoofed = asIdentityDb(pg, "postgres", `SCRAM-SHA-256:${CONSUMER_RUNTIME_ROLE}`);
      await expect(assertRuntimeIdentity(spoofed)).rejects.toThrow("foreign authenticated backend identity");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("startup refuses a trust-auth login with no authenticated identity", async () => {
    const { pg } = await installed();
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      await pg.exec(`SET SESSION AUTHORIZATION search_consumer_runtime`);
      // Trust auth leaves system_user NULL on PG16+: no method proves the
      // identity, so the gate refuses. (PG15 has no system_user signal and
      // keeps working; PGlite is PG18.)
      const trusted = asIdentityDb(pg, CONSUMER_RUNTIME_ROLE, null);
      await expect(assertRuntimeIdentity(trusted)).rejects.toThrow("password-authenticated identity");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("startup refuses a smuggled writer identity behind SET ROLE", async () => {
    const { pg } = await installed();
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      // An owner login hiding behind SET ROLE refuses: session_user is the
      // owner even while current_user names the writer.
      await pg.exec(`SET ROLE search_consumer_runtime`);
      await expect(assertRuntimeIdentity(asDb(pg))).rejects.toThrow("session_user");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("startup refuses a BYPASSRLS or membership-drifted writer login", async () => {
    const { pg: bypass } = await installed();
    try {
      await bypass.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      // A writer with BYPASSRLS is indistinguishable from the runtime login
      // by name alone, so the gate checks the attribute instead.
      await bypass.exec(`ALTER ROLE search_consumer_runtime BYPASSRLS`);
      await bypass.exec(`SET SESSION AUTHORIZATION search_consumer_runtime`);
      await expect(assertRuntimeIdentity(asIdentityDb(bypass))).rejects.toThrow("BYPASSRLS");
    } finally {
      await bypass.close();
    }
    const { pg: drifted } = await installed();
    try {
      await drifted.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      // A writer that inherited a second role via GRANT keeps the writer name
      // on a genuine login, so the gate checks pg_auth_members instead.
      await drifted.exec(`CREATE ROLE widen_nobody LOGIN; GRANT widen_nobody TO search_consumer_runtime`);
      await drifted.exec(`SET SESSION AUTHORIZATION search_consumer_runtime`);
      await expect(assertRuntimeIdentity(asIdentityDb(drifted))).rejects.toThrow("inherited memberships");
    } finally {
      await drifted.close();
    }
  }, 180_000);

  test("startup tolerates exactly the owner's ADMIN creator edge, nothing else granted to the writer", async () => {
    // PGlite's RESET SESSION AUTHORIZATION is a no-op (see above): once the
    // session is the writer it cannot GRANT/REVOKE, so every membership shape
    // is staged as the superuser on its own database before switching.
    // The owner-created shape every platform provisions: a member WITH ADMIN
    // but neither INHERIT nor SET. PGlite's superuser creates without the
    // edge, so each scenario grants its exact shape by hand.
    const scenario = async (grant: string, check: (db: SqlExecutor) => Promise<void>) => {
      const { pg } = await installed();
      try {
        await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
        await pg.exec(`CREATE ROLE edge_owner LOGIN CREATEROLE; ${grant}`);
        await pg.exec(`SET SESSION AUTHORIZATION search_consumer_runtime`);
        await check(asIdentityDb(pg));
      } finally {
        await pg.close();
      }
    };
    await scenario(
      `GRANT search_consumer_runtime TO edge_owner WITH ADMIN OPTION, INHERIT FALSE, SET FALSE`,
      (db) => assertRuntimeIdentity(db),
    );
    // An INHERIT member refuses, even with ADMIN ...
    await scenario(
      `GRANT search_consumer_runtime TO edge_owner WITH ADMIN OPTION, INHERIT TRUE, SET FALSE`,
      (db) => expect(assertRuntimeIdentity(db)).rejects.toThrow("non-creator membership grant"),
    );
    // ... as does a SET member ...
    await scenario(
      `GRANT search_consumer_runtime TO edge_owner WITH ADMIN OPTION, INHERIT FALSE, SET TRUE`,
      (db) => expect(assertRuntimeIdentity(db)).rejects.toThrow("non-creator membership grant"),
    );
    // ... and a member without ADMIN.
    await scenario(
      `GRANT search_consumer_runtime TO edge_owner`,
      (db) => expect(assertRuntimeIdentity(db)).rejects.toThrow("non-creator membership grant"),
    );
  }, 600_000);

  test("startup refuses a database URL carrying startup options", () => {
    expect(() => refuseStartupOptions("postgres://writer:secret@db:5432/hoop?options=-c%20role%3Dwriter")).toThrow(
      "startup options",
    );
    expect(() => refuseStartupOptions("postgres://writer:secret@db:5432/hoop")).not.toThrow();
  });

  test("startup refuses a set PGOPTIONS environment fallback", () => {
    // node-pg resolves missing pool options from PGOPTIONS, so a set variable
    // fails loudly instead of relying on startup options Supavisor drops.
    expect(() => refuseEnvOptions({ PGOPTIONS: "-c role=search_consumer_runtime" })).toThrow(
      "PGOPTIONS",
    );
    expect(() => refuseEnvOptions({ PGOPTIONS: "" })).not.toThrow();
    expect(() => refuseEnvOptions({})).not.toThrow();
  });

  test("the writer pool omits false startup GUCs and refuses PGOPTIONS", async () => {
    // Supavisor drops startup options. The factory emits none and rejects the
    // ambient fallback before construction.
    const saved = process.env.PGOPTIONS;
    try {
      delete process.env.PGOPTIONS;
      const db = supabasePool("postgres://writer:secret@db:5432/hoop", 1);
      try {
        expect((db.pool as unknown as { options?: { options?: unknown } }).options?.options).toBeUndefined();
      } finally {
        await db.end();
      }
      process.env.PGOPTIONS = "-c role=search_consumer_runtime";
      expect(() => supabasePool("postgres://writer:secret@db:5432/hoop", 1)).toThrow("PGOPTIONS");
    } finally {
      if (saved === undefined) delete process.env.PGOPTIONS;
      else process.env.PGOPTIONS = saved;
    }
  });

  test("the tenant gate activates on the composed bootstrap and refuses a disabled or widened gate", async () => {
    const { pg } = await installed();
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      const db = asDb(pg);
      // P1-a activation: the composed ensureSchema provisions exactly
      // tenant_only with forced RLS on both search tables, so the gate
      // passes with no staging. (pg_policies is visible to the writer
      // through its table grants: this also proves the gate can read its
      // own catalog.)
      await pg.exec(`SET ROLE search_consumer_runtime`);
      await assertSearchTenantGate(db);
      await pg.exec(`RESET ROLE`);
      // A tenant_only-shaped policy without enforced row security is a gate
      // billboard, not a gate: refuse until RLS is enabled and forced.
      await pg.exec(`ALTER TABLE search_index.transcript_events DISABLE ROW LEVEL SECURITY`);
      await expect(assertSearchTenantGate(db)).rejects.toThrow("row security not enforced");
      await pg.exec(`ALTER TABLE search_index.transcript_events ENABLE ROW LEVEL SECURITY`);
      await pg.exec(`ALTER TABLE search_index.transcript_events FORCE ROW LEVEL SECURITY`);
      // A permissive TO PUBLIC policy ORs with tenant_only and widens the
      // tenant without naming the role: refuse that too.
      await pg.exec(`CREATE POLICY open_all ON search_index.projection_state AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)`);
      await expect(assertSearchTenantGate(db)).rejects.toThrow("search_index.projection_state");
      await pg.exec(`DROP POLICY open_all ON search_index.projection_state`);
      // Exactly the tenant gate on both tables passes.
      await pg.exec(`SET ROLE search_consumer_runtime`);
      await assertSearchTenantGate(db);
      await pg.exec(`RESET ROLE`);
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("verify refuses a permissive TO PUBLIC search policy that never names the role", async () => {
    const { pg } = await installed();
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      await pg.exec(`CREATE POLICY open_all ON search_index.projection_state AS PERMISSIVE FOR ALL TO PUBLIC USING (true) WITH CHECK (true)`);
      await expect(pg.exec(stripPsqlMeta(readFileSync(VERIFY_SQL, "utf8")))).rejects.toThrow("non-tenant policy");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("verify refuses a tenant_only-shaped policy with a widened USING", async () => {
    const { pg } = await installed();
    try {
      await pg.exec(stripPsqlMeta(readFileSync(ROLE_SQL, "utf8")));
      // Keep the name and shape, widen the predicate: a LIKE/substring
      // verifier would still pass, the exact-expression verifier must not.
      await pg.exec(`DROP POLICY tenant_only ON search_index.projection_state`);
      await pg.exec(`CREATE POLICY tenant_only ON search_index.projection_state AS PERMISSIVE FOR ALL TO PUBLIC
        USING (true OR (org_id = current_setting('bulls96_read.org_id', true) AND workspace_id = current_setting('bulls96_read.workspace_id', true)))
        WITH CHECK (org_id = current_setting('bulls96_read.org_id', true) AND workspace_id = current_setting('bulls96_read.workspace_id', true))`);
      await expect(pg.exec(stripPsqlMeta(readFileSync(VERIFY_SQL, "utf8")))).rejects.toThrow("non-tenant policy");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("a pre-existing elevated role fails the bootstrap", async () => {
    const { pg } = await installed();
    try {
      // installed() provisions the bare role (plus the migration's twelve
      // EXECUTEs, which block DROP ROLE); elevate it in place so the
      // bootstrap meets the pre-existing elevated shape it must refuse.
      await pg.exec(`ALTER ROLE search_consumer_runtime SUPERUSER LOGIN`);
      const roleSql = readFileSync(ROLE_SQL, "utf8");
      await expect(pg.exec(stripPsqlMeta(roleSql))).rejects.toThrow("different attributes");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("reserved role names are refused before any role lookup", async () => {
    const roleSql = readFileSync(ROLE_SQL, "utf8");
    // The guard fires on the name alone, so the real file is executed with
    // only the name constant swapped: owner, reader, and pg_* names fail.
    // Each name gets a fresh instance: the refused script aborts its own
    // transaction, which a shared connection would carry into the next run.
    for (const name of ["postgres", "bulls96_read_api", "pg_read_all_data", "public"]) {
      const swapped = roleSql.replace(
        "v_name text := 'search_consumer_runtime'",
        `v_name text := '${name}'`,
      );
      expect(swapped).not.toBe(roleSql);
      const pg = await migratedPg();
      try {
        // migratedPg provisions the bare role (plus the migration's twelve
        // EXECUTEs, which block DROP ROLE); revoke and drop it so the
        // no-side-effect assertion below is exact.
        await pg.exec(`REVOKE ALL ON ALL FUNCTIONS IN SCHEMA sessions FROM search_consumer_runtime; DROP ROLE search_consumer_runtime`);
        await expect(pg.exec(stripPsqlMeta(swapped))).rejects.toThrow("reserved role name");
        // The refused script aborts its own transaction; roll back so the
        // no-side-effect assertion runs on a clean session.
        await pg.exec(`ROLLBACK`);
        expect(await pg.query(`SELECT count(*)::int AS n FROM pg_roles WHERE rolname='search_consumer_runtime'`))
          .toMatchObject({ rows: [{ n: 0 }] });
      } finally {
        await pg.close();
      }
    }
  }, 300_000);
});

describe("tombstone backstop and freshness (PGlite, real partials, real migrations)", () => {
  async function fixture(): Promise<{ pg: PGlite; db: SqlExecutor; runner: TenantRunner }> {
    const pg = await migratedPg();
    const db = asDb(pg);
    const state = postgresSearchState({ backendId: "test-backend", fromMs: 0 });
    await state.ensureSchema(db);
    await ensureServiceTables(db);
    await ensureIndexSchema(db);
    const runner: TenantRunner = async (orgId, workspaceId, work) =>
      pg.transaction(async (tx) => {
        await tx.query("SELECT set_config('bulls96_read.org_id',$1,true),set_config('bulls96_read.workspace_id',$2,true)", [orgId, workspaceId]);
        return work({
          query: async (text: string, params?: unknown[]) => {
            const r = await tx.query(text, params as unknown[]);
            return { rows: r.rows };
          },
        });
      });
    return { pg, db, runner };
  }

  /** One transcript row with every NOT NULL column the adapter DDL requires. */
  const transcriptRow = (sessionId: string) =>
    `('o','w',1,'${sessionId}','h','m','message','e1','user','u','user','r','','','t','ref','ref1','{}','{}','','','', 'x',1,'x','t','fp',1)`;

  test("a crash after the pointer leaves searchable rows resendable", async () => {
    const { pg, db, runner } = await fixture();
    try {
      // Pointer succeeded but the search write crashed mid-pass: the projection
      // row is incomplete, so freshness must re-send it until it completes.
      // session_index has more columns on the migrated schema; name them.
      await pg.exec(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
        VALUES('o','w','h','s','m','u',now(),now(),'s3','b','96bulls/o/manifest.json','00000000-0000-0000-0000-000000000000');
        INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at,event_projection_epoch,event_projection_ready)
        VALUES('o','w','h','s',now(),now(),3,false);`);
      const state = postgresSearchState({ backendId: "test-backend", fromMs: 0, reader: runner });
      await state.record(asDb(pg), { orgId: "o", workspaceId: "w", harness: "h", sessionId: "s" },
        { revision: 3, rows: 1, complete: false, at: new Date(), canonicalSessionId: "s" });
      const sent: string[] = [];
      const out = await reconcileStaleProjections(db, (t, after) => state.partials(t, { limit: 100, ...(after === undefined ? {} : { after }) }), "96bulls/o", async (b) => {
        sent.push(b);
      });
      expect(out).toMatchObject({ stale: 1, overflow: false });
      expect(sent).toHaveLength(1);
      expect(sent[0]).toContain("96bulls/o/manifest.json");
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("stale sessions page by cursor instead of skipping overflow tenants", async () => {
    const { pg, db, runner } = await fixture();
    try {
      const values = Array.from({ length: 5 }, (_, i) =>
        `('o','w','h','s${i}','m','u',now(),now(),'s3','b','96bulls/o/manifest-${i}.json','00000000-0000-0000-0000-000000000000')`).join(",");
      await pg.exec(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
        VALUES ${values};`);
      const state = postgresSearchState({ backendId: "test-backend", fromMs: 0, reader: runner });
      const sent: string[] = [];
      // Page size 2 forces three pages; all five sessions are re-sent and no
      // tenant is skipped with overflow.
      const out = await reconcileStaleProjections(
        db,
        (t, after) => state.partials(t, { limit: 2, ...(after === undefined ? {} : { after }) }),
        "96bulls/o",
        async (b) => {
          sent.push(b);
        },
      );
      expect(out).toMatchObject({ stale: 5, overflow: false });
      expect(sent).toHaveLength(5);
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("a tombstoned session with leftover rows is re-sent until erased", async () => {
    const { pg, db, runner } = await fixture();
    try {
      await pg.exec(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id,deleted_at)
        VALUES('o','w','h','s','m','u',now(),now(),'s3','b','96bulls/o/manifest.json','00000000-0000-0000-0000-000000000000',now());
        INSERT INTO search_index.transcript_events(org_id,workspace_id,ts_ms,session_id,source,machine_id,kind,event_id,type,user_id,actor_name,actor_role,subagent_id,project_id,task_title,task_ref,task_ref_id,tags,files_touched,tool_name,tool_status,delivery_record_id,content,content_bytes,content_prefix_folded,task_title_folded,fingerprint,version)
        VALUES ${transcriptRow("s")};`);
      const writer = postgresSearchState({ backendId: "test-backend", fromMs: 0 });
      await writer.record(asDb(pg), { orgId: "o", workspaceId: "w", harness: "h", sessionId: "s" },
        { revision: 1, rows: 4, complete: true, at: new Date(), canonicalSessionId: "s" });
      const sent: string[] = [];
      const out = await reconcileTombstonedScopes(db, runner, "test-backend", "96bulls/o", 1000, async (b) => {
        sent.push(b);
      });
      expect(out).toMatchObject({ tombstoned: 1, overflow: false });
      expect(sent).toEqual([JSON.stringify({ reconcile: { key: "96bulls/o/manifest.json" } })]);
      // Erasure commits the way indexSearchScope does: transcript rows gone,
      // complete row_count=0 state recorded. The backstop retires the
      // residue itself: nothing re-sent, the state row deleted, no manual
      // DELETE of projection_state anywhere in this test.
      await pg.exec(`DELETE FROM search_index.transcript_events;`);
      await writer.record(asDb(pg), { orgId: "o", workspaceId: "w", harness: "h", sessionId: "s" },
        { revision: 1, rows: 0, complete: true, at: new Date(), canonicalSessionId: "s" });
      const retired = await reconcileTombstonedScopes(db, runner, "test-backend", "96bulls/o", 1000, async (b) => {
        sent.push(b);
      });
      expect(retired).toMatchObject({ tombstoned: 0, overflow: false });
      expect(sent).toHaveLength(1);
      const remaining = await pg.query(`SELECT count(*)::int AS n FROM search_index.projection_state`);
      expect(remaining.rows[0]).toMatchObject({ n: 0 });
      // Steady state: quiet.
      const clean = await reconcileTombstonedScopes(db, runner, "test-backend", "96bulls/o", 1000, async () => {});
      expect(clean).toMatchObject({ tombstoned: 0, overflow: false });
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("opensearch: no state row re-sends, an erased residue stays retained and quiet", async () => {
    const { pg, db, runner } = await fixture();
    try {
      await pg.exec(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id,deleted_at)
        VALUES('o','w','h','s','m','u',now(),now(),'s3','b','96bulls/o/manifest.json','00000000-0000-0000-0000-000000000000',now());`);
      const writer = postgresSearchState({ backendId: "test-backend", fromMs: 0 });
      const sent: string[] = [];
      const first = await reconcileTombstonedScopes(db, runner, "test-backend", "96bulls/o", 1000, async (b) => {
        sent.push(b);
      }, false);
      expect(first).toMatchObject({ tombstoned: 1, overflow: false });
      expect(sent).toEqual([JSON.stringify({ reconcile: { key: "96bulls/o/manifest.json" } })]);
      await writer.record(asDb(pg), { orgId: "o", workspaceId: "w", harness: "h", sessionId: "s" },
        { revision: 1, rows: 0, complete: true, at: new Date(), canonicalSessionId: "s" });
      const after = await reconcileTombstonedScopes(db, runner, "test-backend", "96bulls/o", 1000, async () => {
        throw new Error("nothing should be re-sent");
      }, false);
      expect(after).toMatchObject({ tombstoned: 0, overflow: false });
      const remaining = await pg.query(`SELECT count(*)::int AS n FROM search_index.projection_state`);
      expect(remaining.rows[0]).toMatchObject({ n: 1 });
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("ten thousand erasure residues retire with no resend and no manual delete", async () => {
    const { pg, db, runner } = await fixture();
    try {
      const N = 10_001;
      const chunk = 1000;
      for (let start = 0; start < N; start += chunk) {
        const end = Math.min(start + chunk, N);
        const pointers: string[] = [];
        const states: string[] = [];
        for (let i = start; i < end; i += 1) {
          pointers.push(`('o','w','h','s${i}','m','u',now(),now(),'s3','b','96bulls/o/manifest-${i}.json','00000000-0000-0000-0000-000000000000',now())`);
          states.push(`('test-backend','o','w','h','s${i}','s${i}',3,0,1,0,true,now())`);
        }
        await pg.exec(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id,deleted_at)
          VALUES ${pointers.join(",")};
          INSERT INTO search_index.projection_state(backend_id,org_id,workspace_id,source,session_id,canonical_session_id,source_epoch,coverage_from_ms,revision,row_count,complete,updated_at)
          VALUES ${states.join(",")};`);
      }
      const sent: string[] = [];
      const out = await reconcileTombstonedScopes(db, runner, "test-backend", "96bulls/o", 1000, async (b) => {
        sent.push(b);
      });
      // The residue retires instead of resending: the same backlog selected
      // forever on the old query, starving later scopes and pinning the
      // high-water mark.
      expect(out).toMatchObject({ tombstoned: 0, overflow: false });
      expect(sent).toHaveLength(0);
      const remaining = await pg.query(`SELECT count(*)::int AS n FROM search_index.projection_state`);
      expect(remaining.rows[0]).toMatchObject({ n: 0 });
    } finally {
      await pg.close();
    }
  }, 300_000);

  test("dead keys no longer block completion: the mark advances past them", async () => {
    const { pg, db, runner } = await fixture();
    try {
      await pg.exec(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
        VALUES('o','w','h','s-dead','m','u',now(),now(),'s3','b','96bulls/o/manifest-dead.json','00000000-0000-0000-0000-000000000000');`);
      const at = new Date("2026-11-01T12:00:00Z");
      // The dead key exhausted its attempts; nothing live is stale.
      await storePending(db, "test-backend", [
        { manifestKey: "96bulls/o/manifest-dead.json", manifestEtag: "e1", attempts: 25, nextAt: new Date(at.getTime() - 1000), lastErrorCode: "x", dead: true },
      ], at);
      const sent: string[] = [];
      const collected = await collectFreshnessSend(
        db,
        "test-backend",
        "96bulls/o",
        async () => ({ sessions: ["s-dead"], overflow: false }),
        runner,
        1000,
        new Set(),
        async (b) => { sent.push(b); },
      );
      // The dead key is filtered before counting: nothing to consume, and it
      // does not appear in the completion counts.
      expect(sent).toEqual([]);
      expect(collected).toMatchObject({ stale: 0, tombstoned: 0, overflow: false });
      // A tick built on this collection completes, so serve advances the
      // high-water mark instead of stalling the listing window forever.
      const io = tickIo(ok);
      io.checkFreshness = async () => ({ stale: collected.stale, tombstoned: collected.tombstoned, overflow: collected.overflow });
      const summary = await runConsumerTick(io, new Date());
      expect(summary).toMatchObject({ collected: 0, failed: 0, complete: true });
      expect(io.calls).toEqual([[]]); // consume ran once, on zero bodies
    } finally {
      await pg.close();
    }
  }, 180_000);

  test("a recorded floor mismatch keeps listing the session", async () => {
    const { pg, db, runner } = await fixture();
    try {
      await pg.exec(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
        VALUES('o','w','h','s','m','u',now(),now(),'s3','b','96bulls/o/manifest.json','00000000-0000-0000-0000-000000000000');
        INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at,event_projection_epoch,event_projection_ready,event_projection_version,event_projected_at,event_projection_sources)
        VALUES('o','w','h','s',now(),now(),3,true,1,now(),'{"96bulls/o/manifest.json": "3"}');`);
      const at = new Date();
      const writer = postgresSearchState({ backendId: "test-backend", fromMs: 0, reader: runner });
      await writer.record(asDb(pg), { orgId: "o", workspaceId: "w", harness: "h", sessionId: "s" },
        { revision: 3, rows: 1, complete: true, at, canonicalSessionId: "s" },
      );
      const sameFloor = postgresSearchState({ backendId: "test-backend", fromMs: 0, reader: runner });
      expect((await sameFloor.partials({ orgId: "o", workspaceId: "w" }, { limit: 100 })).sessions).toEqual([]);
      const otherFloor = postgresSearchState({ backendId: "test-backend", fromMs: 100, reader: runner });
      expect((await otherFloor.partials({ orgId: "o", workspaceId: "w" }, { limit: 100 })).sessions).toEqual(["s"]);
    } finally {
      await pg.close();
    }
  }, 180_000);
});

describe("backoff and high-water math", () => {
  test("retryDelayMs backs off to a one-hour ceiling", () => {
    expect(retryDelayMs(0)).toBe(30_000);
    expect(retryDelayMs(1)).toBe(60_000);
    expect(retryDelayMs(100)).toBe(3_600_000);
    expect(retryDelayMs(-3)).toBe(30_000);
  });
  test("computeSince honors the high-water mark with margin", () => {
    const now = Date.parse("2026-11-01T12:00:00Z");
    expect(computeSince(now, 30 * 60_000, null)).toEqual(new Date(now - 30 * 60_000));
    const recent = new Date(now - 60_000);
    expect(computeSince(now, 30 * 60_000, recent)).toEqual(new Date(now - 30 * 60_000));
    const old = new Date(now - 3 * 60 * 60_000);
    expect(computeSince(now, 30 * 60_000, old)).toEqual(new Date(old.getTime() - HIGH_WATER_MARGIN_MS));
  });
});
