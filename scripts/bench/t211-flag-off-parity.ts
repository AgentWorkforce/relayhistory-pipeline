/**
 * Retained T211 flag-off parity capture.
 *
 * Run from any checkout with TARGET_ROOT pointing at the exact ref to inspect.
 * The output contains the complete ordered SQL text and unstripped search-index
 * log records for a normal S3 notification and a legacy key-only requeue.
 */
import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";

const root = process.env.TARGET_ROOT;
if (!root) throw new Error("TARGET_ROOT is required");
const load = <T>(path: string) => import(pathToFileURL(`${root}/${path}`).href) as Promise<T>;

const fixture = await load<typeof import("../../src/session-read-api/__tests__/stream-fixture.ts")>(
  "src/session-read-api/__tests__/stream-fixture.ts",
);
const replay = await load<typeof import("../../src/session-pipeline/__tests__/replay-fixture.ts")>(
  "src/session-pipeline/__tests__/replay-fixture.ts",
);
const harness = await load<typeof import("../../src/session-pipeline/__tests__/search-index-hosted-harness.ts")>(
  "src/session-pipeline/__tests__/search-index-hosted-harness.ts",
);
const consumer = await load<typeof import("../../src/session-pipeline/consumer.ts")>(
  "src/session-pipeline/consumer.ts",
);

const capture = async <T>(work: () => Promise<T>) => {
  const lines: Array<Record<string, unknown>> = [];
  const out = process.stdout.write;
  const err = process.stderr.write;
  const tap = ((chunk: unknown) => {
    for (const line of String(chunk).split("\n")) {
      if (!line.startsWith("{")) continue;
      try { lines.push(JSON.parse(line)); } catch { /* Retain only structured logs. */ }
    }
    return true;
  }) as typeof process.stdout.write;
  process.stdout.write = tap;
  process.stderr.write = tap;
  try { return { result: await work(), lines }; }
  finally { process.stdout.write = out; process.stderr.write = err; }
};

const sqlSummary = (sql: string[]) => ({
  count: sql.length,
  sequenceSha256: createHash("sha256").update(JSON.stringify(sql)).digest("hex"),
  queries: sql.map((text, index) => ({
    index,
    sha256: createHash("sha256").update(text).digest("hex"),
    text,
  })),
});

await capture(() => replay.warmReplayTemplate());
const cleanup: Array<() => Promise<unknown>> = [];
const scope = await fixture.exportStreamScope(
  [fixture.direct("machine:0", "single-current", fixture.T0)],
  1200,
);
cleanup.push(scope.dispose);
let report: Record<string, unknown>;
try {
  const rig = await harness.hostedRig(scope, cleanup);
  await capture(() => rig.tick({}));
  const key = scope.keys[0]!;
  const requeue = { ...rig.messages[0]!, body: JSON.stringify({ reconcile: { key } }) };
  const s3 = {
    messageId: "s3-single",
    body: JSON.stringify({ Records: [{
      eventSource: "aws:s3",
      eventName: "ObjectCreated:Put",
      eventTime: "2026-11-30T00:00:00.000Z",
      s3: { object: { key: encodeURIComponent(key), size: 1, eTag: "notification-etag-is-not-proof", sequencer: "0A" } },
    }] }),
  };
  report = { ref: process.env.EVIDENCE_REF ?? "unknown" };
  for (const [name, record] of [["legacy-key-only-requeue", requeue], ["normal-s3", s3]] as const) {
    rig.sql.length = 0;
    const run = await capture(() => {
      const currentRig = rig as typeof rig & {
        consumer?: (extra: Record<string, unknown>) => Parameters<typeof consumer.processBatch>[1];
        tick?: (extra: Record<string, unknown>) => ReturnType<typeof consumer.processBatch>;
        messages: Array<{ messageId: string; body: string }>;
      };
      if (currentRig.consumer) return consumer.processBatch([record], currentRig.consumer({ skipCurrent: false }));
      currentRig.messages.splice(0, currentRig.messages.length, record);
      return currentRig.tick!({ skipCurrent: false });
    });
    report[name] = {
      result: run.result,
      sql: sqlSummary(rig.sql.map((entry) => entry.sql)),
      logs: run.lines.filter((line) => line.stage === "search-index"),
    };
  }
} finally {
  for (const dispose of cleanup.reverse()) await capture(dispose);
  await capture(() => replay.closeReplayTemplate());
}
process.stdout.write(`${JSON.stringify(report!, null, 2)}\n`);
