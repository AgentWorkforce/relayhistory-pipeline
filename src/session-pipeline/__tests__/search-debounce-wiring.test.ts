/**
 * SEARCH_INDEX_DEBOUNCE_SECONDS wiring: the Lambda's strict env grammar (default off, invalid fails init), the
 * runtime deps it sets, the SQS requeue body (unchanged without options), the reconcile body's `debounced_at`
 * parse, and the log field. The search-pass behaviour itself is in search-index-debounce.pglite.test.ts.
 * Synthetic, secret-free values only.
 */
import { describe, expect, test } from "bun:test";
import { BUSY_REQUEUE_DELAY_SECONDS, lambdaEnv, requeueMessage, runtimeFromSecret, searchIndexDebounceFromEnv } from "../lambda.ts";
import { parseQueueBody, requeueBody, validDebounceMark } from "../s3-events.ts";
import { sanitizeLogField } from "../../shared/log.ts";

const base = {
  AWS_REGION: "us-east-1", PIPELINE_RAW_S3_BUCKET: "b", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true",
  SESSION_PIPELINE_SECRET_ARN: "synthetic", SESSION_PIPELINE_QUEUE_URL: "https://sqs.invalid/q",
};
const secret = JSON.stringify({ hoopdb_url: "postgresql://synthetic.invalid/fixture", clickhouse: { url: "http://127.0.0.1:1", user: "u", password: "p", database: "d" } });
const MARK = "2026-12-08T10:11:12.123456Z";

describe("SEARCH_INDEX_DEBOUNCE_SECONDS grammar", () => {
  test("unset, empty and 0 are off; 1..900 are the window", () => {
    for (const off of [undefined, "", "0"]) expect(searchIndexDebounceFromEnv({ SEARCH_INDEX_DEBOUNCE_SECONDS: off })).toBeUndefined();
    expect(searchIndexDebounceFromEnv({})).toBeUndefined();
    for (const [raw, n] of [["1", 1], ["60", 60], ["300", 300], ["900", 900]] as const) expect(searchIndexDebounceFromEnv({ SEARCH_INDEX_DEBOUNCE_SECONDS: raw })).toBe(n);
  });

  test("anything else fails naming the variable, never the value", () => {
    for (const bad of ["901", "1000", "-1", "+5", "05", "00", " 60", "60 ", "6e1", "60.0", "1.5", "0x10", "true", "on", "NaN", "Infinity"]) {
      let message = "";
      try { searchIndexDebounceFromEnv({ SEARCH_INDEX_DEBOUNCE_SECONDS: bad }); } catch (e) { message = (e as Error).message; }
      expect(message).toBe("session pipeline: SEARCH_INDEX_DEBOUNCE_SECONDS must be an integer from 0 to 900");
    }
  });

  test("lambdaEnv: unset leaves no field; set needs the search stage; an invalid value fails init", () => {
    expect("searchDebounceSeconds" in lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1" })).toBe(false);
    expect("searchDebounceSeconds" in lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SEARCH_INDEX_DEBOUNCE_SECONDS: "0" })).toBe(false);
    expect(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SEARCH_INDEX_DEBOUNCE_SECONDS: "300" }).searchDebounceSeconds).toBe(300);
    expect(() => lambdaEnv({ ...base, SEARCH_INDEX_DEBOUNCE_SECONDS: "300" })).toThrow("SEARCH_INDEX_DEBOUNCE_SECONDS needs SEARCH_INDEX_ENABLED=1");
    expect(() => lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SEARCH_INDEX_DEBOUNCE_SECONDS: "abc" })).toThrow("SEARCH_INDEX_DEBOUNCE_SECONDS must be an integer from 0 to 900");
  });

  test("runtime: only a set window puts searchDebounceSeconds on the consumer deps, never on the search deps", async () => {
    for (const [value, expected] of [[undefined, undefined], ["0", undefined], ["120", 120]] as const) {
      const env = lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", ...(value === undefined ? {} : { SEARCH_INDEX_DEBOUNCE_SECONDS: value }) });
      const rt = runtimeFromSecret(env, secret, "synthetic-generation");
      try {
        expect("searchDebounceSeconds" in rt.deps).toBe(expected !== undefined);
        expect(rt.deps.searchDebounceSeconds).toBe(expected);
        // The search deps are shared with the search-jobs pass, which must never be debounced.
        expect("debounce" in rt.deps.search!).toBe(false);
      } finally {
        await (rt.deps.pointer.db as unknown as { end(): Promise<void> }).end();
      }
    }
  });
});

describe("requeueMessage (the Lambda's SQS SendMessage body)", () => {
  test("without options: the requeue body (the key and the requeued marker: s3-events.ts requeueBody) and the busy delay", () => {
    expect(requeueMessage("https://sqs.invalid/q", "96bulls/o/k/manifest.json")).toEqual({
      QueueUrl: "https://sqs.invalid/q", MessageBody: JSON.stringify({ reconcile: { key: "96bulls/o/k/manifest.json", requeued: true } }), DelaySeconds: BUSY_REQUEUE_DELAY_SECONDS,
    });
    expect(requeueMessage("q", "k", undefined, undefined, {})).toEqual(requeueMessage("q", "k"));
  });

  test("debounced: the delay (clamped to 1..900, whole seconds) and the mark in the reconcile body", () => {
    expect(requeueMessage("q", "k", undefined, undefined, { delaySeconds: 240, debouncedAt: MARK })).toEqual({
      QueueUrl: "q", MessageBody: JSON.stringify({ reconcile: { key: "k", requeued: true, debounced_at: MARK } }), DelaySeconds: 240,
    });
    expect(requeueMessage("q", "k", undefined, undefined, { delaySeconds: 0 }).DelaySeconds).toBe(1);
    expect(requeueMessage("q", "k", undefined, undefined, { delaySeconds: 2000 }).DelaySeconds).toBe(900);
    expect(requeueMessage("q", "k", undefined, undefined, { delaySeconds: 12.2 }).DelaySeconds).toBe(13);
    expect(requeueMessage("q", "k", undefined, undefined, { delaySeconds: Number.NaN }).DelaySeconds).toBe(BUSY_REQUEUE_DELAY_SECONDS);
    // Busy with a carried mark: the busy delay.
    expect(requeueMessage("q", "k", undefined, undefined, { debouncedAt: MARK }).DelaySeconds).toBe(BUSY_REQUEUE_DELAY_SECONDS);
  });

  test("the body parses back to the same key and mark", () => {
    const parsed = parseQueueBody(requeueMessage("q", "k", undefined, undefined, { delaySeconds: 5, debouncedAt: MARK }).MessageBody);
    expect(parsed).toEqual({ kind: "events", events: [{ provider: "s3", key: "k", debouncedAt: MARK }], origin: "requeue" });
  });

  test("both extensions: the latency fields (oldest upload time, or the no-uploads marker) AND the debounce mark and delay", () => {
    const AT = "2026-12-08T10:00:00.000Z";
    expect(requeueMessage("q", "k", AT, undefined, { delaySeconds: 240, debouncedAt: MARK })).toEqual({
      QueueUrl: "q", MessageBody: JSON.stringify({ reconcile: { key: "k", requeued: true, oldest_event_time: AT, debounced_at: MARK } }), DelaySeconds: 240,
    });
    expect(requeueMessage("q", "k", undefined, true, { delaySeconds: 240, debouncedAt: MARK }).MessageBody)
      .toBe(JSON.stringify({ reconcile: { key: "k", requeued: true, no_uploads: true, debounced_at: MARK } }));
    expect(requeueMessage("q", "k", AT, undefined, { delaySeconds: 240, debouncedAt: MARK }).MessageBody).toBe(requeueBody("k", AT, undefined, MARK));
    // Without debounce options: the latency body alone, the busy delay.
    expect(requeueMessage("q", "k", AT)).toEqual({ QueueUrl: "q", MessageBody: requeueBody("k", AT), DelaySeconds: BUSY_REQUEUE_DELAY_SECONDS });
    expect(parseQueueBody(requeueMessage("q", "k", AT, undefined, { delaySeconds: 5, debouncedAt: MARK }).MessageBody))
      .toEqual({ kind: "events", events: [{ provider: "s3", key: "k", oldestEventTime: AT, debouncedAt: MARK }], origin: "requeue" });
    expect(parseQueueBody(requeueMessage("q", "k", undefined, true, { delaySeconds: 5, debouncedAt: MARK }).MessageBody))
      .toEqual({ kind: "events", events: [{ provider: "s3", key: "k", noUploads: true, debouncedAt: MARK }], origin: "requeue" });
  });
});

describe("reconcile body debounced_at", () => {
  test("only the exact database shape is read; anything else leaves the event fresh", () => {
    for (const bad of ["2026-12-08T10:11:12Z", "2026-12-08 10:11:12.123456+00", "2026-12-08T10:11:12.123456+00:00", "", 1733650000, null, {},
      // The shape, but not a UTC calendar instant (Postgres would refuse the cast with 22008).
      "2026-02-30T00:00:00.000000Z", "2025-02-29T00:00:00.000000Z", "2026-04-31T00:00:00.000000Z", "2026-13-01T00:00:00.000000Z",
      "2026-00-10T00:00:00.000000Z", "2026-12-00T00:00:00.000000Z", "2026-12-08T24:00:00.000000Z", "2026-12-08T10:60:00.000000Z",
      "2026-12-08T10:00:60.000000Z", "0000-01-01T00:00:00.000000Z"])
      expect(parseQueueBody(JSON.stringify({ reconcile: { key: "k", debounced_at: bad } }))).toEqual({ kind: "events", events: [{ provider: "s3", key: "k" }], origin: "sweep" });
    // Real instants keep their rendered microseconds.
    for (const good of ["2024-02-29T23:59:59.999999Z", "2026-12-31T00:00:00.000000Z", "0001-01-01T00:00:00.000000Z", MARK]) {
      expect(validDebounceMark(good)).toBe(true);
      expect(parseQueueBody(JSON.stringify({ reconcile: { key: "k", debounced_at: good } }))).toEqual({ kind: "events", events: [{ provider: "s3", key: "k", debouncedAt: good }], origin: "sweep" });
    }
    // S3 notification records never carry it.
    const s3 = JSON.stringify({ Records: [{ eventSource: "aws:s3", eventName: "ObjectCreated:Put", s3: { object: { key: "a", debounced_at: MARK } } }] });
    expect((parseQueueBody(s3) as { events: Array<Record<string, unknown>> }).events[0]!.debouncedAt).toBeUndefined();
  });
});

describe("remaining_s log field", () => {
  test("a bounded integer only", () => {
    expect(sanitizeLogField("remaining_s", 240)).toBe(240);
    expect(sanitizeLogField("remaining_s", 5000)).toBe(900);
    for (const bad of [-1, 1.5, "240", null]) expect(sanitizeLogField("remaining_s", bad)).toBeUndefined();
  });
});
