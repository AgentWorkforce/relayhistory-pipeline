/** session-created-v1.ts without a database: the flag and its no-op cases, the response classes and the backoff. */
import { describe, expect, test } from "bun:test";
import {
  BACKOFF_CAP_S, MAX_ATTEMPTS, PAUSE_S, RETRY_AFTER_MAX_S, SESSION_CREATED_V1_PATH, backoffSeconds, classify, selfhostSessionCreatedV1, sessionCreatedV1Settings,
} from "../session-created-v1.ts";

const SECRET = "staging-session-created-secret-0001";
const ON = { SESSION_CREATED_V1_ENABLED: "true", SESSION_CREATED_V1_CONTROL_URL: "https://control.staging.test", SESSION_CREATED_V1_CONTROL_SECRET: SECRET };

function logger() {
  const lines: { message: string; fields: Record<string, unknown> }[] = [];
  const at = (message: string, fields: Record<string, unknown> = {}) => void lines.push({ message, fields });
  return { lines, log: { info: at, warn: at, error: at } };
}

describe("SESSION_CREATED_V1_ENABLED", () => {
  test("only the exact value true enables it", () => {
    expect(sessionCreatedV1Settings(ON, logger().log)).toEqual({ endpoint: "https://control.staging.test" + SESSION_CREATED_V1_PATH, secret: SECRET });
    for (const v of [undefined, "", "false", "TRUE", "True", "1", "on", "yes", " true", "true "]) {
      const l = logger();
      expect(sessionCreatedV1Settings({ ...ON, SESSION_CREATED_V1_ENABLED: v }, l.log)).toBeUndefined();
      // A malformed value says so once; unset, empty and false are silent.
      expect(l.lines.length).toBe(v === undefined || v === "" || v === "false" ? 0 : 1);
    }
  });

  test("enabled without a Control URL or secret is a no-op, said once, never naming a value", () => {
    for (const env of [
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: undefined },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: "" },
      { ...ON, SESSION_CREATED_V1_CONTROL_SECRET: undefined },
      { ...ON, SESSION_CREATED_V1_CONTROL_SECRET: "" },
      { ...ON, SESSION_CREATED_V1_CONTROL_SECRET: "short" },
      { ...ON, SESSION_CREATED_V1_CONTROL_SECRET: "has a space in it, so not a header value" },
      // Not a bare https origin: plain http to a public host, a path, credentials, a query.
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: "http://control.staging.test" },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: "https://control.staging.test/internal" },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: `https://u:${SECRET}@control.staging.test` },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: "https://control.staging.test/?x=1" },
      { ...ON, SESSION_CREATED_V1_CONTROL_URL: SECRET },
    ]) {
      const l = logger();
      expect(sessionCreatedV1Settings(env, l.log)).toBeUndefined();
      expect(l.lines).toHaveLength(1);
      expect(JSON.stringify(l.lines)).not.toContain(SECRET);
    }
    // Loopback http is allowed (local proof), as for every other destination.
    expect(sessionCreatedV1Settings({ ...ON, SESSION_CREATED_V1_CONTROL_URL: "http://127.0.0.1:8787" }, logger().log)?.endpoint).toBe("http://127.0.0.1:8787" + SESSION_CREATED_V1_PATH);
  });

  test("the S3 ledger is fenced off: enabled, it builds nothing and says why", () => {
    const l = logger();
    let built = false;
    expect(selfhostSessionCreatedV1(ON, { run: async () => { throw new Error("no SQL"); }, s3: true, log: l.log, seams: { start: false, onSender: () => { built = true; } } })).toBeUndefined();
    expect(built).toBe(false);
    expect(l.lines.map((x) => x.fields.reason)).toEqual(["s3_ledger"]);
    // Off: nothing at all, on either ledger.
    expect(selfhostSessionCreatedV1({}, { run: async () => ({ rows: [] }), s3: false, log: l.log })).toBeUndefined();
  });
});

describe("Control's answers", () => {
  const r = (status: number, body = "", headers: Record<string, string> = {}) => new Response(status === 204 ? null : body, { status, headers });
  test("2xx delivered; 409 and 422/400 settled without retry; timeouts, 429, 5xx and the rest retried", async () => {
    expect(await classify(r(200, "{}"), 1, () => 0, 0)).toEqual({ outcome: "delivered", status: 200, code: null });
    expect(await classify(r(204), 1, () => 0, 0)).toMatchObject({ outcome: "delivered" });
    expect(await classify(r(409, JSON.stringify({ error: "key_claimed" })), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 409, code: "key_claimed" });
    expect(await classify(r(409, JSON.stringify({ error: { code: "event_mismatch" } })), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 409, code: "event_mismatch" });
    expect(await classify(r(409, JSON.stringify({ code: "tombstoned" })), 1, () => 0, 0)).toEqual({ outcome: "tombstoned", status: 409, code: "tombstoned" });
    expect(await classify(r(409, "<html>"), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 409, code: "conflict" });
    expect(await classify(r(409, JSON.stringify({ error: "something_else" })), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 409, code: "conflict" });
    expect(await classify(r(422), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 422, code: "malformed" });
    expect(await classify(r(400), 1, () => 0, 0)).toEqual({ outcome: "quarantined", status: 400, code: "bad_request" });
    expect(await classify(undefined, 1, () => 0, 0, "timeout")).toMatchObject({ outcome: "retry", status: null, code: "timeout" });
    expect(await classify(undefined, 1, () => 0, 0, "network")).toMatchObject({ outcome: "retry", code: "network" });
    expect(await classify(r(429, "", { "retry-after": "30" }), 1, () => 0, 0)).toEqual({ outcome: "retry", status: 429, code: "throttled", retryAfterSeconds: 30 });
    expect(await classify(r(503, "", { "retry-after": new Date(60_000).toUTCString() }), 1, () => 0, 0)).toMatchObject({ outcome: "retry", status: 503, retryAfterSeconds: 60 });
    expect(await classify(r(500), 1, () => 0, 0)).toMatchObject({ outcome: "retry", status: 500, code: "unavailable" });
    // A refused credential or route is not the event's fault: refunded, paused, never exhausted.
    for (const status of [401, 403, 404]) {
      expect(await classify(r(status), 1, () => 0, 0)).toEqual({ outcome: "retry", status, code: `http_${status}`, retryAfterSeconds: PAUSE_S, refund: true });
      expect(await classify(r(status), MAX_ATTEMPTS, () => 0, 0)).toMatchObject({ outcome: "retry", refund: true });
    }
    expect(await classify(r(418), 1, () => 0, 0)).toMatchObject({ outcome: "retry", code: "http_418" });
    expect(await classify(r(302, "", { location: "https://elsewhere.test" }), 1, () => 0, 0)).toMatchObject({ outcome: "retry", code: "http_302" });
    // The attempt bound turns any retry into exhausted.
    expect(await classify(r(503), MAX_ATTEMPTS, () => 0, 0)).toEqual({ outcome: "exhausted", status: 503, code: "unavailable" });
    expect(await classify(undefined, MAX_ATTEMPTS, () => 0, 0, "timeout")).toEqual({ outcome: "exhausted", status: null, code: "timeout" });
  });

  test("backoff is exponential, jittered within [half, whole], capped, and never under Retry-After", () => {
    expect(backoffSeconds(1, () => 0)).toBe(1);
    expect(backoffSeconds(1, () => 1)).toBe(2);
    expect(backoffSeconds(4, () => 0)).toBe(8);
    expect(backoffSeconds(4, () => 0.999)).toBe(16);
    for (let a = 1; a <= MAX_ATTEMPTS + 5; a++)
      for (const x of [0, 0.3, 0.999]) expect(backoffSeconds(a, () => x)).toBeLessThanOrEqual(BACKOFF_CAP_S);
    expect(backoffSeconds(1, () => 0, 600)).toBe(600);
    expect(backoffSeconds(1, () => 0, 10 ** 9)).toBe(RETRY_AFTER_MAX_S);
  });
});
