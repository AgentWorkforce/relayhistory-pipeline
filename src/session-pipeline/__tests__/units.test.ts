import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { signV4, type awsJsonCall } from "../aws-json.ts";
import { decodeS3Key, MIN_USABLE_EVENT_TIME_MS, parseQueueBody, requeueBody, sequencerAfter, usableEventTimeMs } from "../s3-events.ts";
import { SUPABASE_PROD_CA_2021 } from "../supabase-ca.ts";
import { analysisDeps, analysisSourceReadonlyUrl, BUSY_REQUEUE_DELAY_SECONDS, handler, lambdaEnv, parseSecret, queueRecords, runtimeFromSecret, semanticCopyDeps, semanticTickState, sqsRequeue } from "../lambda.ts";
import { processBatch, sentTimestampMs } from "../consumer.ts";
import { semanticFailureReason } from "../../search-features/semantic-copy-job.ts";
import { searchIndexLimits, SEARCH_INDEX_DEFAULT_LIMITS, REPLAY_SEARCH_INDEX_LIMITS } from "../search-index.ts";

const here = (p: string) => fileURLToPath(new URL(p, import.meta.url));

describe("SigV4 for JSON-protocol services", () => {
  test("matches the AWS documentation example (IAM ListUsers, 2015-08-30)", () => {
    const headers = signV4({
      method: "GET",
      url: new URL("https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08"),
      service: "iam",
      region: "us-east-1",
      headers: { "content-type": "application/x-www-form-urlencoded; charset=utf-8" },
      body: "",
      credentials: { accessKeyId: "AKIDEXAMPLE", secretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY" },
      now: new Date("2015-08-30T12:36:00Z"),
    });
    expect(headers.authorization).toBe(
      "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7",
    );
    expect(headers.host).toBeUndefined();
  });

  test("signs the session token", () => {
    const headers = signV4({
      method: "POST",
      url: new URL("https://sqs.us-east-1.amazonaws.com/"),
      service: "sqs",
      region: "us-east-1",
      headers: {},
      body: "{}",
      credentials: { accessKeyId: "AKID", secretAccessKey: "secret", sessionToken: "token" },
      now: new Date("2026-11-01T00:00:00Z"),
    });
    expect(headers["x-amz-security-token"]).toBe("token");
    expect(headers.authorization).toContain("SignedHeaders=host;x-amz-date;x-amz-security-token");
  });
});

const KEY = "96bulls/org_1/v1/ws=ws_1/m=srv_ab/h=claude/d=2026/11/01/s=sess 1/manifest.json";
const s3Body = (eventName: string, object: Record<string, unknown>) =>
  JSON.stringify({
    Records: [
      {
        eventVersion: "2.1",
        eventSource: "aws:s3",
        eventName,
        eventTime: "2026-11-01T18:00:00.000Z",
        s3: { bucket: { name: "bucket" }, object },
      },
    ],
  });

describe("S3 event notifications", () => {
  test("a put carries key, ETag, version and sequencer", () => {
    const parsed = parseQueueBody(
      s3Body("ObjectCreated:Put", {
        key: "96bulls/org_1/v1/ws%3Dws_1/m%3Dsrv_ab/h%3Dclaude/d%3D2026/11/01/s%3Dsess+1/manifest.json",
        size: 10,
        eTag: "abc",
        versionId: "v1",
        sequencer: "0055AED6DCD90281E5",
      }),
    );
    expect(parsed).toEqual({
      kind: "events",
      events: [
        {
          provider: "s3",
          key: KEY,
          bucket: "bucket",
          etag: "abc",
          version: "v1",
          size: 10,
          eventTime: "2026-11-01T18:00:00.000Z",
          sequencer: "0055AED6DCD90281E5",
        },
      ],
      origin: "s3",
    });
  });

  test("a version delete and a delete marker are deletes without an identity", () => {
    for (const name of ["ObjectRemoved:Delete", "ObjectRemoved:DeleteMarkerCreated"]) {
      const parsed = parseQueueBody(s3Body(name, { key: "a", versionId: "v9", sequencer: "01" }));
      expect(parsed).toEqual({
        kind: "events",
        events: [{ provider: "s3", key: "a", bucket: "bucket", eventTime: "2026-11-01T18:00:00.000Z", sequencer: "01", deleted: true }],
        origin: "s3",
      });
    }
  });

  test("restores, replication and other sources are ignored; the test event is recognized", () => {
    expect(parseQueueBody(s3Body("ObjectRestore:Completed", { key: "a" }))).toEqual({ kind: "events", events: [], origin: "s3" });
    expect(parseQueueBody(JSON.stringify({ Records: [{ eventSource: "aws:sqs", eventName: "ObjectCreated:Put", s3: { object: { key: "a" } } }] }))).toEqual({
      kind: "events",
      events: [],
      origin: "s3",
    });
    expect(parseQueueBody(JSON.stringify({ Service: "Amazon S3", Event: "s3:TestEvent", Bucket: "b" }))).toEqual({ kind: "test" });
    expect(parseQueueBody("not json")).toEqual({ kind: "invalid" });
    expect(parseQueueBody(JSON.stringify({ reconcile: {} }))).toEqual({ kind: "invalid" });
  });

  test("reconcile bodies become puts", () => {
    expect(parseQueueBody(JSON.stringify({ reconcile: { key: KEY, etag: "e" } }))).toEqual({
      kind: "events",
      events: [{ provider: "s3", key: KEY, etag: "e" }],
      origin: "sweep",
    });
  });

  test("a requeue body: key, the requeued marker, and the oldest upload event time only when known", () => {
    for (const none of [undefined, ""]) expect(requeueBody(KEY, none)).toBe(JSON.stringify({ reconcile: { key: KEY, requeued: true } }));
    expect(requeueBody(KEY)).toBe(JSON.stringify({ reconcile: { key: KEY, requeued: true } }));
    const carried = requeueBody(KEY, "2026-11-01T18:00:00.000Z");
    expect(carried).toBe(JSON.stringify({ reconcile: { key: KEY, requeued: true, oldest_event_time: "2026-11-01T18:00:00.000Z" } }));
    expect(parseQueueBody(carried)).toEqual({ kind: "events", events: [{ provider: "s3", key: KEY, oldestEventTime: "2026-11-01T18:00:00.000Z" }], origin: "requeue" });
    expect(parseQueueBody(requeueBody(KEY))).toEqual({ kind: "events", events: [{ provider: "s3", key: KEY }], origin: "requeue" });
  });

  test("old-shaped reconcile bodies still parse: sweep unless they carry a time; only a literal true marks a requeue", () => {
    // The body every build before the marker requeued, and the sweep's two shapes: origin sweep.
    expect(parseQueueBody(JSON.stringify({ reconcile: { key: KEY } }))).toEqual({ kind: "events", events: [{ provider: "s3", key: KEY }], origin: "sweep" });
    expect(parseQueueBody(JSON.stringify({ reconcile: { key: KEY, etag: "e", version: "v1" } }))).toEqual({
      kind: "events",
      events: [{ provider: "s3", key: KEY, etag: "e", version: "v1" }],
      origin: "sweep",
    });
    // A requeue written with a time but before the marker: requeue.
    expect(parseQueueBody(JSON.stringify({ reconcile: { key: KEY, oldest_event_time: "2026-11-01T18:00:00.000Z" } }))).toEqual({
      kind: "events",
      events: [{ provider: "s3", key: KEY, oldestEventTime: "2026-11-01T18:00:00.000Z" }],
      origin: "requeue",
    });
    for (const bad of [123, null, "", { at: 1 }]) {
      expect(parseQueueBody(JSON.stringify({ reconcile: { key: KEY, oldest_event_time: bad } }))).toEqual({ kind: "events", events: [{ provider: "s3", key: KEY }], origin: "sweep" });
    }
    for (const marker of ["true", 1, false, null, {}]) {
      expect(parseQueueBody(JSON.stringify({ reconcile: { key: KEY, requeued: marker } }))).toEqual({ kind: "events", events: [{ provider: "s3", key: KEY }], origin: "sweep" });
    }
    // The marker never reaches the event a stage reads.
    expect(parseQueueBody(requeueBody(KEY, "2026-11-01T18:00:00.000Z"))).not.toMatchObject({ events: [{ requeued: true }] });
  });

  test("the Lambda's SQS records reach the consumer with SentTimestamp only; it is used only as a positive integer", () => {
    // SQS writes epoch ms as a decimal string.
    const SENT_MS = Date.parse("2026-11-01T10:00:00.000Z");
    const SENT = String(SENT_MS);
    type SqsRecord = Parameters<typeof queueRecords>[0][number];
    const records = queueRecords([
      { messageId: "m1", body: "b1", eventSource: "aws:sqs", attributes: { SentTimestamp: SENT, SenderId: "AIDAEXAMPLE", ApproximateReceiveCount: "1" } },
      { messageId: "m2", body: "b2" },
      // Not a shape SQS sends, but never a throw.
      { messageId: "m3", body: "b3", attributes: null } as unknown as SqsRecord,
    ]);
    expect(records).toEqual([
      { messageId: "m1", body: "b1", sentTimestamp: SENT },
      { messageId: "m2", body: "b2", sentTimestamp: undefined },
      { messageId: "m3", body: "b3", sentTimestamp: undefined },
    ]);
    expect(JSON.stringify(records)).not.toContain("AIDA");
    expect(sentTimestampMs(SENT)).toBe(SENT_MS);
    expect(sentTimestampMs(SENT_MS)).toBe(SENT_MS);
    for (const bad of [undefined, null, "", "0", 0, -5, "-5", "1.5", 1.5, "1e12", " 1", "9".repeat(17), Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1, "abc", true, {}]) {
      expect(sentTimestampMs(bad)).toBeUndefined();
    }
    // An epoch-near or pre-S3 SentTimestamp is not a queue wait; the floor itself is usable.
    for (const early of [1, "1", MIN_USABLE_EVENT_TIME_MS - 1, String(MIN_USABLE_EVENT_TIME_MS - 1)]) expect(sentTimestampMs(early)).toBeUndefined();
    expect(sentTimestampMs(String(MIN_USABLE_EVENT_TIME_MS))).toBe(MIN_USABLE_EVENT_TIME_MS);
  });

  test("usable event times: parseable, at or after 2006-03-14 (S3's launch); never the epoch or earlier", () => {
    expect(MIN_USABLE_EVENT_TIME_MS).toBe(Date.parse("2006-03-14T00:00:00.000Z"));
    expect(usableEventTimeMs("2026-11-01T18:00:00.000Z")).toBe(Date.parse("2026-11-01T18:00:00.000Z"));
    expect(usableEventTimeMs("2006-03-14T00:00:00.000Z")).toBe(MIN_USABLE_EVENT_TIME_MS);
    // A future time is usable: the age clamps to 0 downstream.
    expect(usableEventTimeMs("2099-01-01T00:00:00.000Z")).toBe(Date.parse("2099-01-01T00:00:00.000Z"));
    for (const bad of [undefined, "", "not a time", "1970-01-01T00:00:00.000Z", "1969-12-31T23:59:59.000Z", "0001-01-01T00:00:00.000Z", "2006-03-13T23:59:59.999Z"]) {
      expect(usableEventTimeMs(bad)).toBeUndefined();
    }
  });

  test("a requeue body marks a pass that covered no upload only when it carries no time; the marker parses as requeue and never as a field a stage reads", () => {
    expect(requeueBody(KEY, undefined, true)).toBe(JSON.stringify({ reconcile: { key: KEY, requeued: true, no_uploads: true } }));
    // A time wins over the marker; false or absent writes neither.
    expect(requeueBody(KEY, "2026-11-01T18:00:00.000Z", true)).toBe(JSON.stringify({ reconcile: { key: KEY, requeued: true, oldest_event_time: "2026-11-01T18:00:00.000Z" } }));
    expect(requeueBody(KEY, undefined, false)).toBe(JSON.stringify({ reconcile: { key: KEY, requeued: true } }));
    expect(parseQueueBody(requeueBody(KEY, undefined, true))).toEqual({ kind: "events", events: [{ provider: "s3", key: KEY, noUploads: true }], origin: "requeue" });
    // Only a literal true counts; on a body with a time the marker is ignored.
    for (const marker of ["true", 1, false, null, {}]) {
      expect(parseQueueBody(JSON.stringify({ reconcile: { key: KEY, no_uploads: marker } }))).toEqual({ kind: "events", events: [{ provider: "s3", key: KEY }], origin: "sweep" });
    }
    expect(parseQueueBody(JSON.stringify({ reconcile: { key: KEY, oldest_event_time: "2026-11-01T18:00:00.000Z", no_uploads: true } }))).toEqual({
      kind: "events",
      events: [{ provider: "s3", key: KEY, oldestEventTime: "2026-11-01T18:00:00.000Z" }],
      origin: "requeue",
    });
  });

  test("the Lambda's requeue dep sends one SendMessage: the requeue body with the carried time when known, the fixed delay", async () => {
    type Call = Parameters<typeof awsJsonCall>[0];
    const calls: Call[] = [];
    const creds = { accessKeyId: "AKIDEXAMPLE", secretAccessKey: "secret-example" };
    const requeue = sqsRequeue(
      { region: "us-east-1", queueUrl: "https://sqs.example.invalid/queue" },
      (async (args: Call) => void calls.push(args)) as typeof awsJsonCall,
      () => creds,
    );
    await requeue(KEY, "2026-11-01T18:00:00.000Z");
    await requeue(KEY);
    await requeue(KEY, undefined);
    await requeue(KEY, undefined, true);
    expect(BUSY_REQUEUE_DELAY_SECONDS).toBe(60);
    const sent = (body: string) => ({
      service: "sqs",
      target: "AmazonSQS.SendMessage",
      region: "us-east-1",
      body: { QueueUrl: "https://sqs.example.invalid/queue", MessageBody: body, DelaySeconds: 60 },
      credentials: creds,
    });
    expect(calls).toEqual([
      sent(JSON.stringify({ reconcile: { key: KEY, requeued: true, oldest_event_time: "2026-11-01T18:00:00.000Z" } })),
      sent(JSON.stringify({ reconcile: { key: KEY, requeued: true } })),
      sent(JSON.stringify({ reconcile: { key: KEY, requeued: true } })),
      sent(JSON.stringify({ reconcile: { key: KEY, requeued: true, no_uploads: true } })),
    ]);
    // The exact bytes the consumer reads back on the next pass.
    expect(parseQueueBody(calls[0]!.body.MessageBody as string)).toEqual({
      kind: "events",
      events: [{ provider: "s3", key: KEY, oldestEventTime: "2026-11-01T18:00:00.000Z" }],
      origin: "requeue",
    });
  });

  test("events carry the provider they are parsed for; omitted, s3 (the Lambda's)", () => {
    const put = s3Body("ObjectCreated:Put", { key: "a", eTag: "e", sequencer: "01" });
    const del = s3Body("ObjectRemoved:Delete", { key: "a", sequencer: "02" });
    const rec = JSON.stringify({ reconcile: { key: KEY, etag: "e" } });
    for (const provider of ["gcs", "s3"] as const) {
      for (const body of [put, del, rec]) {
        const parsed = parseQueueBody(body, provider);
        expect(parsed.kind).toBe("events");
        if (parsed.kind === "events") expect(parsed.events.map((e) => e.provider)).toEqual([provider]);
      }
    }
    for (const body of [put, del, rec]) expect(parseQueueBody(body)).toEqual(parseQueueBody(body, "s3"));
  });

  test("key decoding and sequencer order", () => {
    expect(decodeS3Key("a+b%2Bc")).toBe("a b+c");
    expect(decodeS3Key("%E0%A4%A")).toBeNull();
    expect(sequencerAfter("0055AED6DCD90281E6", "0055AED6DCD90281E5")).toBe(true);
    expect(sequencerAfter("0055AED6DCD90281E5", "0055AED6DCD90281E5FF")).toBe(false);
    expect(sequencerAfter("01", undefined)).toBe(true);
    expect(sequencerAfter(undefined, "01")).toBe(false);
  });
});

describe("pinned inputs", () => {
  test("the inlined Supabase CA is the pinned certificate", () => {
    expect(SUPABASE_PROD_CA_2021).toBe(readFileSync(here("../../../certs/supabase-prod-ca-2021.crt"), "utf8"));
  });

  test("the vendored ClickHouse helpers are unmodified copies", () => {
    const source = JSON.parse(readFileSync(here("../vendor/search-index/SOURCE.json"), "utf8")) as { files: Record<string, string> };
    expect(Object.keys(source.files).sort()).toEqual(["clickhouse.ts", "reconcile.ts", "rows.ts", "schema.ts"]);
    for (const [file, digest] of Object.entries(source.files))
      expect(createHash("sha256").update(readFileSync(here(`../vendor/search-index/${file}`))).digest("hex")).toBe(digest);
  });
});

describe("configuration", () => {
  const base = {
    AWS_REGION: "us-east-1",
    PIPELINE_RAW_S3_BUCKET: "b",
    PIPELINE_KEY_PREFIX: "/96bulls/",
    PIPELINE_ORG_FROM_PREFIX: "true",
    SESSION_PIPELINE_SECRET_ARN: "arn",
    SESSION_PIPELINE_QUEUE_URL: "https://sqs",
  };

  test("search index limits stay 64 MiB / 100k / 500k unless the replay stage is on", () => {
    const original = { maxScopeBytes: 64 * 1024 * 1024, maxScopeEvents: 100_000, maxRows: 500_000, insertBatch: 5_000 };
    expect({ ...SEARCH_INDEX_DEFAULT_LIMITS }).toEqual(original);
    expect(searchIndexLimits(lambdaEnv(base).replayPagesEnabled)).toEqual(original);
    expect(searchIndexLimits(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1" }).replayPagesEnabled)).toEqual(original);
    expect(searchIndexLimits(lambdaEnv({ ...base, SESSION_REPLAY_PAGES_ENABLED: "true" }).replayPagesEnabled)).toEqual(original);
    const raised = { maxScopeBytes: 256 * 1024 * 1024, maxScopeEvents: 1_000_000, maxRows: 1_000_000, insertBatch: 5_000 };
    expect(searchIndexLimits(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SESSION_REPLAY_PAGES_ENABLED: "1" }).replayPagesEnabled)).toEqual(raised);
    expect({ ...REPLAY_SEARCH_INDEX_LIMITS }).toEqual(raised);
    // The lambda wires the search stage through this switch, never a raised constant.
    const lambdaSource = readFileSync(here("../lambda.ts"), "utf8");
    expect(lambdaSource).toContain("limits: searchIndexLimits(env.replayPagesEnabled),");
    expect(lambdaSource).not.toContain("REPLAY_SEARCH_INDEX_LIMITS");
  });

  test("defaults keep the search index and fan-out off", () => {
    expect(lambdaEnv(base)).toMatchObject({ keyPrefix: "96bulls", searchEnabled: false, replayPagesEnabled: false, fanout: "off" });
    expect(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SESSION_REPLAY_PAGES_ENABLED: "1", PIPELINE_FANOUT: "postgres" })).toMatchObject({ searchEnabled: true, replayPagesEnabled: true, fanout: "postgres" });
  });

  test("large-scope handoff stays off unless SESSION_LARGE_READ_HANDOFF_ENABLED is exactly 1", () => {
    expect(lambdaEnv(base).largeScopeHandoffEnabled).toBe(false);
    for (const v of ["0", "", "true", "yes", " 1"])
      expect(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SESSION_LARGE_READ_HANDOFF_ENABLED: v }).largeScopeHandoffEnabled).toBe(false);
    expect(lambdaEnv({ ...base, SESSION_LARGE_READ_HANDOFF_ENABLED: "1" }).largeScopeHandoffEnabled).toBe(true);
    // deps.large (the only routing call) is wired behind that switch alone: flag off, no route.
    const lambdaSource = readFileSync(here("../lambda.ts"), "utf8");
    expect(lambdaSource).toContain("if(env.largeScopeHandoffEnabled&&(env.searchEnabled||env.replayPagesEnabled))deps.large=");
    expect(lambdaSource.match(/deps\.large\s*=/g)).toHaveLength(1);
  });

  test("desktop catalog: only the literal \"1\" enables it; SEARCH_INDEX_ENABLED=1 alone never does", () => {
    expect(lambdaEnv(base).desktopCatalogEnabled).toBe(false);
    expect(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1" })).toMatchObject({ searchEnabled: true, desktopCatalogEnabled: false });
    expect(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SESSION_DESKTOP_CATALOG_ENABLED: "1" })).toMatchObject({ searchEnabled: true, desktopCatalogEnabled: true });
    for (const value of ["", "0", "true", "TRUE", "yes", "on", " 1", "1 ", "01", "2"])
      expect(lambdaEnv({ ...base, SEARCH_INDEX_ENABLED: "1", SESSION_DESKTOP_CATALOG_ENABLED: value }).desktopCatalogEnabled).toBe(false);
    // The search deps carry the switch only when it is on, so the off path's deps are unchanged.
    const lambdaSource = readFileSync(here("../lambda.ts"), "utf8");
    expect(lambdaSource).toContain("...(env.desktopCatalogEnabled ? { desktopCatalog: true as const } : {}),");
  });

  test("refuses the single-tenant layout and unknown fan-out", () => {
    expect(() => lambdaEnv({ ...base, PIPELINE_ORG_FROM_PREFIX: undefined })).toThrow(/ORG_FROM_PREFIX/);
    expect(() => lambdaEnv({ ...base, PIPELINE_FANOUT: "sqs" })).toThrow(/FANOUT/);
  });

  test("adapter selection: unset is today's lambda + clickhouse; other runtimes or backends are refused", () => {
    expect(() => lambdaEnv(base)).not.toThrow();
    expect(() => lambdaEnv({ ...base, PIPELINE_RUNTIME: "lambda", SEARCH_INDEX_BACKEND: "clickhouse" })).not.toThrow();
    expect(() => lambdaEnv({ ...base, PIPELINE_RUNTIME: "workers" })).toThrow(/PIPELINE_RUNTIME/);
    expect(() => lambdaEnv({ ...base, SEARCH_INDEX_BACKEND: "opensearch" })).toThrow(/SEARCH_INDEX_BACKEND/);
    expect(() => lambdaEnv({ ...base, SEARCH_INDEX_BACKEND: "nope" })).toThrow(/unknown/);
  });

  test("secret shape is checked without echoing values", () => {
    expect(parseSecret(JSON.stringify({ hoopdb_url: "postgresql://u:p@h:5432/db" })).hoopdb_url).toContain("postgresql://");
    let message = "";
    try {
      parseSecret(JSON.stringify({ hoopdb_url: "mysql://hunter2" }));
    } catch (error) {
      message = (error as Error).message;
    }
    expect(message).toBe("session pipeline secret has no hoopdb_url");
    expect(() => parseSecret(JSON.stringify({ hoopdb_url: "postgres://x", clickhouse: { url: "https://c", user: "u", password: "", database: "d" } }))).toThrow(
      /clickhouse.password/,
    );
  });

  test("openai_api_key is optional; when present it must be a non-empty string, and no error echoes it", () => {
    expect(parseSecret(JSON.stringify({ hoopdb_url: "postgres://x" })).openai_api_key).toBeUndefined();
    expect(parseSecret(JSON.stringify({ hoopdb_url: "postgres://x", openai_api_key: "sk-test-1" })).openai_api_key).toBe("sk-test-1");
    for (const bad of ["", "   ", 42, null]) {
      let message = "";
      try {
        parseSecret(JSON.stringify({ hoopdb_url: "postgres://x", openai_api_key: bad }));
      } catch (error) {
        message = (error as Error).message;
      }
      expect(message).toBe("session pipeline secret openai_api_key must be a non-empty string when present");
    }
  });
});

describe("brief schedule invocation", () => {
  test("with SESSION_BRIEF_ENABLED unset or not exactly true it returns before init: no env, secret or pool is needed", async () => {
    const saved = process.env.SESSION_BRIEF_ENABLED;
    try {
      for (const value of [undefined, "false", "TRUE", "1"]) {
        if (value === undefined) delete process.env.SESSION_BRIEF_ENABLED;
        else process.env.SESSION_BRIEF_ENABLED = value;
        // lambdaEnv() would throw here (no AWS_REGION, bucket or secret ARN): reaching init fails the test.
        expect(await handler({ brief: true })).toEqual({ ok: true });
      }
    } finally {
      if (saved === undefined) delete process.env.SESSION_BRIEF_ENABLED;
      else process.env.SESSION_BRIEF_ENABLED = saved;
    }
  });

  test("enabled, a failed init is logged and answered ok:false, never thrown", async () => {
    const saved = { e: process.env.SESSION_BRIEF_ENABLED, r: process.env.AWS_REGION };
    try {
      process.env.SESSION_BRIEF_ENABLED = "true";
      delete process.env.AWS_REGION;
      expect(await handler({ brief: true })).toEqual({ ok: false });
    } finally {
      if (saved.e === undefined) delete process.env.SESSION_BRIEF_ENABLED;
      else process.env.SESSION_BRIEF_ENABLED = saved.e;
      if (saved.r !== undefined) process.env.AWS_REGION = saved.r;
    }
  });
});

test("analysis cache defaults off before runtime init and rejects invalid readonly source secret shape",async()=>{const saved=process.env.SESSION_ANALYSIS_CACHE_ENABLED;try{for(const value of [undefined,"0","true"]){if(value===undefined)delete process.env.SESSION_ANALYSIS_CACHE_ENABLED;else process.env.SESSION_ANALYSIS_CACHE_ENABLED=value;expect(await handler({analysisCache:true})).toEqual({ok:true});expect(await handler({analysisCacheReconcile:true})).toEqual({ok:true})}expect(()=>parseSecret(JSON.stringify({hoopdb_url:"postgres://fixture",analysis_source_readonly_url:"mysql://fixture"}))).not.toThrow();expect(()=>analysisSourceReadonlyUrl("mysql://fixture")).toThrow(/readonly_url/)}finally{if(saved===undefined)delete process.env.SESSION_ANALYSIS_CACHE_ENABLED;else process.env.SESSION_ANALYSIS_CACHE_ENABLED=saved}});

describe("analysis source secret field is validated only in the analysis branch", () => {
  const base = { AWS_REGION: "us-east-1", PIPELINE_RAW_S3_BUCKET: "b", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true", SESSION_PIPELINE_SECRET_ARN: "arn", SESSION_PIPELINE_QUEUE_URL: "https://sqs", SEARCH_INDEX_ENABLED: "1" };
  const secret = (field: Record<string, unknown>) => JSON.stringify({ hoopdb_url: "postgres://u:p@127.0.0.1:1/db", clickhouse: { url: "https://ch.example", user: "u", password: "p", database: "d" }, ...field });
  test("flag off + malformed field: search init succeeds and analysis stays unavailable", () => {
    for (const field of [{ analysis_source_readonly_url: "mysql://hunter2" }, { analysis_source_readonly_url: 42 }, { analysis_source_readonly_url: "" }]) {
      const rt = runtimeFromSecret(lambdaEnv(base), secret(field), "fixture-generation");
      expect(rt.deps.search).toBeDefined();
      expect(rt.analysis).toBeUndefined();
      expect(() => analysisDeps(rt)).toThrow("analysis cache runtime unavailable");
    }
  });
  test("flag on + missing or malformed field: only the analysis branch fails, search unaffected, no value echoed", () => {
    const env = lambdaEnv({ ...base, SESSION_ANALYSIS_CACHE_ENABLED: "1" });
    expect(env.analysisCacheEnabled).toBe(true);
    for (const [field, error] of [[{}, /readonly source configuration.*missing/], [{ analysis_source_readonly_url: "mysql://hunter2" }, /must be a postgres URL/]] as const) {
      const rt = runtimeFromSecret(env, secret(field), "fixture-generation");
      expect(rt.deps.search).toBeDefined();
      let message = "";
      try { analysisDeps(rt); } catch (e) { message = (e as Error).message; }
      expect(message).toMatch(error);
      expect(message).not.toContain("hunter2");
      expect(rt.analysis).toBeUndefined();
      expect(rt.deps.search).toBeDefined();
    }
    const ok = runtimeFromSecret(env, secret({ analysis_source_readonly_url: "postgres://ro:p@127.0.0.1:1/db" }), "fixture-generation");
    const deps = analysisDeps(ok);
    expect(analysisDeps(ok)).toBe(deps);
    expect(deps.db).toBe(ok.deps.pointer.db);
  });
});
test("semantic copier default-off returns before runtime/secret initialization",async()=>{const previous=process.env.SESSION_SEMANTIC_COPY_ENABLED;try{delete process.env.SESSION_SEMANTIC_COPY_ENABLED;expect(await handler({semanticCopy:true})).toEqual({ok:true})}finally{if(previous===undefined)delete process.env.SESSION_SEMANTIC_COPY_ENABLED;else process.env.SESSION_SEMANTIC_COPY_ENABLED=previous}});

describe("semantic copier config is validated only in the semantic-copy branch", () => {
  const base = { AWS_REGION: "us-east-1", PIPELINE_RAW_S3_BUCKET: "b", PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true", SESSION_PIPELINE_SECRET_ARN: "arn", SESSION_PIPELINE_QUEUE_URL: "https://sqs", SEARCH_INDEX_ENABLED: "1", SESSION_SEMANTIC_COPY_ENABLED: "1" };
  const ch = { url: "https://ch.example", user: "u", password: "p", database: "d" };
  const secret = (field: Record<string, unknown>) => JSON.stringify({ hoopdb_url: "postgres://u:p@127.0.0.1:1/db", ...field });
  const good = { clickhouse: ch, analysis_source_readonly_url: "postgres://ro:p@127.0.0.1:1/db" };
  test("flag on + incomplete or malformed config: shared init and SQS batches succeed, only the semantic branch fails with a reason code", async () => {
    const cases: [Record<string, string>, Record<string, unknown>, string][] = [
      // No clickhouse block is only parseable with search off.
      [{ SEARCH_INDEX_ENABLED: "0" }, { analysis_source_readonly_url: good.analysis_source_readonly_url }, "config_incomplete"],
      [{}, { clickhouse: ch }, "config_incomplete"],
      [{ SESSION_SEARCH_FEATURE_SOURCE_ID: "" }, good, "config_incomplete"],
      [{}, { clickhouse: ch, analysis_source_readonly_url: "mysql://hunter2" }, "config_invalid"],
      [{}, { clickhouse: ch, analysis_source_readonly_url: "postgres://ro:hunter2@[bad" }, "config_invalid"],
    ];
    for (const [extra, field, reason] of cases) {
      const env = lambdaEnv({ SESSION_SEARCH_FEATURE_SOURCE_ID: "legacy-main", ...base, ...extra });
      expect(env.semanticCopyEnabled).toBe(true);
      const rt = runtimeFromSecret(env, secret(field), "fixture-generation");
      expect(rt.semanticCopy).toBeUndefined();
      // The SQS path runs on this runtime: a test event is acked and an unreadable body goes to the DLQ, no copier involved.
      expect(await processBatch([{ messageId: "m1", body: JSON.stringify({ Event: "s3:TestEvent" }) }, { messageId: "m2", body: "not json" }], rt.deps)).toEqual({ batchItemFailures: [{ itemIdentifier: "m2" }] });
      let error: { message?: string; reason?: string } = {};
      try { semanticCopyDeps(rt); } catch (e) { error = e as typeof error; }
      expect(error.reason).toBe(reason);
      expect(error.message).not.toContain("hunter2");
      expect(rt.semanticCopy).toBeUndefined();
    }
    const ok = runtimeFromSecret(lambdaEnv({ ...base, SESSION_SEARCH_FEATURE_SOURCE_ID: "legacy-main" }), secret(good), "fixture-generation");
    const copy = semanticCopyDeps(ok);
    expect(semanticCopyDeps(ok)).toBe(copy);
  });
  test("per-kind failure reasons are codes, never error text", () => {
    expect(semanticFailureReason(Object.assign(new Error("x"), { reason: "source_authority_unverified" }))).toBe("source_authority_unverified");
    expect(semanticFailureReason(Object.assign(new Error("permission denied for postgres://ro:hunter2@h/db"), { code: "42501" }))).toBe("sqlstate_42501");
    expect(semanticFailureReason(new TypeError("postgres://ro:hunter2@h/db cannot be parsed"))).toBe("TypeError");
    expect(semanticFailureReason(Object.assign(new Error("x"), { reason: "postgres://ro:hunter2@h/db" }))).toBe("unclassified");
    expect(semanticFailureReason(undefined)).toBe("unknown");
  });
  test("flag off: no semantic secret is carried and the copier is unavailable", () => {
    const rt = runtimeFromSecret(lambdaEnv({ ...base, SESSION_SEMANTIC_COPY_ENABLED: "0" }), secret({ clickhouse: ch }), "fixture-generation");
    expect(rt.semanticSecret).toBeUndefined();
    expect(() => semanticCopyDeps(rt)).toThrow("semantic copier unavailable");
  });
  test("flag on, a failed tick is logged and answered ok:false, never thrown", async () => {
    const saved = { e: process.env.SESSION_SEMANTIC_COPY_ENABLED, r: process.env.AWS_REGION };
    try {
      process.env.SESSION_SEMANTIC_COPY_ENABLED = "1";
      delete process.env.AWS_REGION;
      expect(await handler({ semanticCopy: true })).toEqual({ ok: false });
    } finally {
      if (saved.e === undefined) delete process.env.SESSION_SEMANTIC_COPY_ENABLED;
      else process.env.SESSION_SEMANTIC_COPY_ENABLED = saved.e;
      if (saved.r !== undefined) process.env.AWS_REGION = saved.r;
    }
  });
});

describe("semanticTickState", () => {
  const s = (failed: number, e: boolean, b: boolean, er: string, br: string) => semanticTickState({ failed, eventComplete: e, briefComplete: b, reasons: { event: er, brief: br } });
  test("derives failed, complete, idle and continuation", () => {
    expect(s(1, true, true, "idle", "idle")).toBe("failed");
    expect(s(0, true, true, "idle", "idle")).toBe("complete");
    expect(s(0, false, false, "idle", "complete")).toBe("idle");
    expect(s(0, false, false, "idle", "paged")).toBe("continuation");
  });
});
