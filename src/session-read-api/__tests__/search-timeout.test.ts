/**
 * READ_API_SEARCH_TIMEOUT_MS (self-host service only): the deadline of one index-backed read, 3000..10000 ms;
 * unset keeps the 3000 ms default. The parse is strict and never echoes the value; the hosted Lambda refuses to
 * start with it set and the read Worker refuses every request. The configured deadline reaches the backend call.
 * Every SearchIndexError's bounded detail code is logged on the 503. No database or network: ClickHouse is a stub,
 * pg.Pool a recorder.
 */
import { afterEach, beforeEach, describe, expect, spyOn, test } from "bun:test";
import pg from "pg";
import type { ClickHouseClient } from "../../session-pipeline/vendor/search-index/clickhouse.ts";
import { SearchIndexError } from "@rhc/search-index/contracts.ts";
import { AuthError, createReadApi, type VerifiedIdentity } from "../app.ts";
import { READ_API_SEARCH_TIMEOUT_MS, SEARCH_TIMEOUT_MS_MAX, SEARCH_TIMEOUT_MS_MIN, parseSearchTimeoutMs } from "../config.ts";
import { readApiDepsFromSecret, READER_LOGIN_SQL, searchTimeoutMs } from "../lambda.ts";
import { logLine } from "../../shared/log.ts";
import { selfhostSearchComposition } from "../server.ts";
import { handle, type Env } from "../../../packages/session-read-worker/src/index.ts";
import { READER_LOGIN_ROW, readerLoginAnswer } from "./reader-login-support.ts";
import { memoryLiveness } from "./support.ts";

const INVALID = `session read api: ${READ_API_SEARCH_TIMEOUT_MS} must be a whole number of milliseconds in ${SEARCH_TIMEOUT_MS_MIN}..${SEARCH_TIMEOUT_MS_MAX}`;
const SERVICE_ONLY = `session read api: ${READ_API_SEARCH_TIMEOUT_MS} is served only by the self-host service`;
const BAD_VALUES = ["2999", "10001", "0", "-3000", "3000.5", "3e3", " 5000", "5000 ", "05000", "abc", "s3cret-value", "99999999999999999999"];
const env = (value?: string) => (value === undefined ? {} : { [READ_API_SEARCH_TIMEOUT_MS]: value }) as NodeJS.ProcessEnv;
const ID: VerifiedIdentity = { userId: "u-1", orgId: "org-a", workspaceId: "ws-a", scopes: ["rth:read"] };

describe("parseSearchTimeoutMs / searchTimeoutMs (strict parse, service entry only)", () => {
  test("unset and empty keep the default on either entry", () => {
    for (const value of [undefined, ""]) {
      expect(parseSearchTimeoutMs(value)).toBeUndefined();
      for (const entry of ["service", "lambda"] as const) expect(searchTimeoutMs(env(value), entry)).toBeUndefined();
    }
  });

  test("a whole number in range is the service's deadline, bounds included", () => {
    for (const value of [SEARCH_TIMEOUT_MS_MIN, 5000, SEARCH_TIMEOUT_MS_MAX]) {
      expect(parseSearchTimeoutMs(String(value))).toBe(value);
      expect(searchTimeoutMs(env(String(value)), "service")).toBe(value);
    }
  });

  test("any value refuses the hosted Lambda rather than being ignored", () => {
    expect(() => searchTimeoutMs(env("5000"), "lambda")).toThrow(SERVICE_ONLY);
  });

  test("a bad value refuses on either entry, naming the variable and range, never echoing the value", () => {
    for (const value of BAD_VALUES) {
      for (const entry of ["service", "lambda"] as const) {
        let message = "";
        try { searchTimeoutMs(env(value), entry); } catch (error) { message = (error as Error).message; }
        expect(message).toBe(INVALID);
        expect(message).not.toContain("s3cret");
      }
    }
  });
});

describe("startup wiring", () => {
  const RealPool = pg.Pool;
  const SERVICE_ENV = {
    RELAYHISTORY_SELFHOST_READ_API: "true",
    READ_API_COMPLETE_SINCE: "epoch",
    SESSION_POSTGRES_TLS_PROFILE: "supabase",
    SEARCH_INDEX_POSTGRES_BACKEND_ID: "selfhost-pg",
  } as NodeJS.ProcessEnv;
  let pools = 0;
  const answer = async (text: string) => ({ rows: text === READER_LOGIN_SQL ? [{ ...READER_LOGIN_ROW }] : readerLoginAnswer(text) ?? [] });
  class RecordingPool {
    constructor() { pools++; }
    on() { return this; }
    async query(text: string) { return answer(text); }
    async connect() { return { query: async (text: string) => answer(text), release() {} }; }
    async end() {}
  }
  beforeEach(() => { pools = 0; pg.Pool = RecordingPool as unknown as typeof pg.Pool; });
  afterEach(() => { pg.Pool = RealPool; });

  test("the hosted Lambda refuses a value before any pool is built; unset builds without the dep", async () => {
    const secret = JSON.stringify({ supabase_url: "postgresql://reader:pw@db.example.internal:5432/history", clickhouse: { url: "https://ch.example.internal:8443", user: "u", password: "p", database: "relay_search" } });
    const base = { READ_API_COMPLETE_SINCE: "epoch" } as NodeJS.ProcessEnv;
    const error = await readApiDepsFromSecret(secret, { ...base, ...env("5000") }).then(() => null, (e: Error) => e);
    expect(error?.message).toBe(SERVICE_ONLY);
    expect(pools).toBe(0);
    const built = await readApiDepsFromSecret(secret, base);
    expect("timeoutMs" in built.deps).toBe(false);
    await built.close();
  });

  test("the self-host service sets the dep only when configured, and refuses a bad value without echoing it", async () => {
    const secret = JSON.stringify({ supabase_url: "postgresql://reader:pw@db.selfhost.internal:6543/history" });
    const build = (e: NodeJS.ProcessEnv) => readApiDepsFromSecret(secret, e, selfhostSearchComposition(e), { entry: "service" });
    const on = await build({ ...SERVICE_ENV, ...env("8000") });
    expect(on.deps.timeoutMs).toBe(8000);
    await on.close();
    for (const value of [undefined, ""]) {
      const off = await build({ ...SERVICE_ENV, ...env(value) });
      expect("timeoutMs" in off.deps).toBe(false);
      await off.close();
    }
    const error = await build({ ...SERVICE_ENV, ...env("s3cret-value") }).then(() => null, (e: Error) => e);
    expect(error?.message).toBe(INVALID);
  });
});

describe("the read Worker refuses READ_API_SEARCH_TIMEOUT_MS", () => {
  afterEach(() => { (console.error as { mockRestore?: () => void }).mockRestore?.(); });
  const base = {
    CLICKHOUSE_URL: "https://ch.test.example", CLICKHOUSE_USER: "u", CLICKHOUSE_PASSWORD: "p", CLICKHOUSE_DATABASE: "d",
    READ_API_ORIGIN: "https://read.test.example", READ_API_COMPLETE_SINCE: "epoch",
    RELAYAUTH_JWKS_URL: "https://auth.test.example/jwks", RELAYAUTH_ISSUER: "https://relayauth.dev",
  };
  const ctx = { waitUntil: () => {}, passThroughOnException: () => {} } as never;
  const overrides = { connect: async () => { throw new Error("no database in this test"); }, fetcher: (async () => new Response("{}", { status: 500 })) as never };
  const status = async (value?: string) =>
    (await handle(new Request("https://read.test.example/v1/sessions/s-1/events?workspace=ws"), { ...base, ...env(value) } as unknown as Env, ctx, overrides as never)).status;

  test("a valid or bad value: every request 503, logged as missing_READ_API_SEARCH_TIMEOUT_MS, value never logged", async () => {
    const errors = spyOn(console, "error").mockImplementation(() => {});
    for (const value of ["5000", "s3cret-value"]) {
      errors.mockClear();
      expect(await status(value)).toBe(503);
      const lines = errors.mock.calls.map((c) => c.map(String).join(" "));
      expect(lines.some((l) => l.includes("missing_READ_API_SEARCH_TIMEOUT_MS"))).toBe(true);
      expect(lines.some((l) => l.includes("s3cret-value"))).toBe(false);
    }
  });

  test("unset and empty: served as before (401 without a token)", async () => {
    for (const value of [undefined, ""]) expect(await status(value)).toBe(401);
  });
});

/** A ClickHouse stub that records each select's deadline and optionally fails the search page. */
function stubCh(fail?: Error) {
  const deadlines: number[] = [];
  const ch: ClickHouseClient = {
    database: "relay_search",
    async command() {},
    async insert() {},
    async select<T>(query: string, options?: { timeoutMs?: number }) {
      if (typeof options?.timeoutMs === "number") deadlines.push(options.timeoutMs);
      if (fail && !query.includes("search_ingest_session_state") && !query.includes("in_workspace")) throw fail;
      return [] as T[];
    },
  };
  return { ch, deadlines };
}

function api(ch: ClickHouseClient, timeoutMs?: number) {
  const logs: Record<string, unknown>[] = [];
  const app = createReadApi({
    verify: async (t) => {
      if (t !== "good") throw new AuthError(401, "invalid_token", "token is not valid");
      return ID;
    },
    ch,
    liveness: memoryLiveness({}).liveness,
    completeSinceMs: 0,
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
    log: (f) => logs.push(f),
  });
  const get = (path: string) => app.request(path, { headers: { authorization: "Bearer good" } });
  return { get, logs };
}

describe("the deadline reaches the index read", () => {
  test("unset: every index read keeps 3000 ms; configured: every index read uses it", async () => {
    const off = stubCh();
    expect((await api(off.ch).get("/v1/events?workspace=ws-a&q=needle&limit=20")).status).toBe(200);
    expect(off.deadlines.length).toBeGreaterThan(0);
    expect(new Set(off.deadlines)).toEqual(new Set([3000]));
    const on = stubCh();
    expect((await api(on.ch, 8000).get("/v1/events?workspace=ws-a&q=needle&limit=20")).status).toBe(200);
    expect(on.deadlines.length).toBe(off.deadlines.length);
    expect(new Set(on.deadlines)).toEqual(new Set([8000]));
  });
});

describe("503 logging names every bounded SearchIndexError detail", () => {
  test("a bounded detail beyond the old four is logged; the response body is unchanged", async () => {
    for (const detail of ["partial_results", "http_5xx", "credentials", "http_429:bulk_items_812"]) {
      const { get, logs } = api(stubCh(new SearchIndexError("unavailable", true, detail)).ch);
      const r = await get("/v1/events?workspace=ws-a&q=x&limit=20");
      expect(r.status).toBe(503);
      expect(((await r.json()) as { error: unknown }).error).toEqual({ code: "backend_unavailable", message: "read backend unavailable" });
      const line = logs.find((entry) => entry.reason === "unavailable")!;
      expect(line).toMatchObject({ error_code: "SearchIndexError", error_detail: detail, status: 503 });
      expect(JSON.parse(logLine("info", "session read", line))).toMatchObject({ error_detail: detail });
    }
  });

  test("a detail that is not an identifier code, or another error's detail, is never logged", async () => {
    const shaped = Object.assign(new Error("pg"), { detail: "timeout" });
    for (const fail of [new SearchIndexError("unavailable", true, "Key (id)=(secret)"), new SearchIndexError("unavailable", true, "secret-backend-detail"), new SearchIndexError("unavailable", true), shaped]) {
      const { get, logs } = api(stubCh(fail).ch);
      expect((await get("/v1/events?workspace=ws-a&q=x&limit=20")).status).toBe(503);
      const line = logs.find((entry) => entry.reason === "unavailable")!;
      expect(line).not.toHaveProperty("error_detail");
      expect(JSON.stringify(line)).not.toContain("secret");
    }
  });

  test("a long bounded detail is cut to 256 characters", async () => {
    const { get, logs } = api(stubCh(new SearchIndexError("unavailable", true, "a".repeat(300))).ch);
    await get("/v1/events?workspace=ws-a&q=x&limit=20");
    expect(logs.find((entry) => entry.reason === "unavailable")!.error_detail).toBe("a".repeat(256));
  });
});
