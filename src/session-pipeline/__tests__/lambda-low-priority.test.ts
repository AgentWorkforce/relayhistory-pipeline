import { describe, expect, test } from "bun:test";
import type { ConsumerDeps } from "../consumer.ts";
import { BUSY_REQUEUE_DELAY_SECONDS, invocationDeps, lowPriorityDeps, lowPriorityQueueUrlFromEnv, queueLane, type QueueMessage, type Runtime } from "../lambda.ts";

// Synthetic identifiers only.
const LIVE = "https://sqs.us-east-1.amazonaws.com/111111111111/96bulls-aws-synthetic-session-events";
const LOW = "https://sqs.us-east-1.amazonaws.com/111111111111/96bulls-aws-synthetic-session-events-low";
const arn = (name: string) => `arn:aws:sqs:us-east-1:111111111111:${name}`;

describe("SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL", () => {
  test("unset or empty is off; a queue URL other than the live queue is on", () => {
    expect(lowPriorityQueueUrlFromEnv({ SESSION_PIPELINE_QUEUE_URL: LIVE })).toBeUndefined();
    expect(lowPriorityQueueUrlFromEnv({ SESSION_PIPELINE_QUEUE_URL: LIVE, SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL: "" })).toBeUndefined();
    expect(lowPriorityQueueUrlFromEnv({ SESSION_PIPELINE_QUEUE_URL: LIVE, SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL: LOW })).toBe(LOW);
  });

  test("anything else fails init naming the variable (the live queue itself would loop work back)", () => {
    for (const bad of [LIVE, "http://sqs.us-east-1.amazonaws.com/111111111111/q", "https://example.invalid/111111111111/q", `${LOW}/x`, "1", " "])
      expect(() => lowPriorityQueueUrlFromEnv({ SESSION_PIPELINE_QUEUE_URL: LIVE, SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL: bad })).toThrow(/SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL/);
  });
});

describe("queueLane: a batch is low only when every record came from the low-priority queue", () => {
  const low = { eventSourceARN: arn("96bulls-aws-synthetic-session-events-low") };
  const live = { eventSourceARN: arn("96bulls-aws-synthetic-session-events") };
  test("by the queue name at the end of the source ARN", () => {
    expect(queueLane([low, low], LOW)).toBe("low");
    expect(queueLane([live], LOW)).toBe("live");
    // A mixed batch cannot come from one mapping; it is treated as live (the conservative lane: work still runs).
    expect(queueLane([low, live], LOW)).toBe("live");
    expect(queueLane([{}], LOW)).toBe("live");
    expect(queueLane([], LOW)).toBe("live");
  });
  test("without the variable every batch is live", () => {
    expect(queueLane([low], undefined)).toBe("live");
  });
});

describe("lowPriorityDeps: the lane decides where work goes", () => {
  const base = { pointer: {} as ConsumerDeps["pointer"], requeue: async () => {} } as ConsumerDeps;
  const sends: QueueMessage[] = [];
  const send = async (message: QueueMessage) => void sends.push(message);
  const env = { region: "us-east-1", lowPriorityQueueUrl: LOW };

  test("unset: the deps are returned unchanged, on either lane", () => {
    expect(lowPriorityDeps({ region: "us-east-1" }, base, "live", send)).toBe(base);
    expect(lowPriorityDeps({ region: "us-east-1" }, base, "low", send)).toBe(base);
  });

  test("live: superseded scopes go to the low queue with its own delay; requeues stay on the live queue", async () => {
    sends.length = 0;
    const deps = lowPriorityDeps(env, base, "live", send);
    expect(deps.requeue).toBe(base.requeue);
    await deps.lowPriority!("k1");
    // A reconcile body for the key, no delay of its own.
    expect(sends).toEqual([{ QueueUrl: LOW, MessageBody: JSON.stringify({ reconcile: { key: "k1" } }) }]);
  });

  test("low: nothing is handed on, and every requeue goes back to the low queue after the busy delay", async () => {
    sends.length = 0;
    const deps = lowPriorityDeps(env, base, "low", send);
    expect(deps.lowPriority).toBeUndefined();
    await deps.requeue!("k2");
    expect(sends).toEqual([{ QueueUrl: LOW, MessageBody: JSON.stringify({ reconcile: { key: "k2", requeued: true } }), DelaySeconds: BUSY_REQUEUE_DELAY_SECONDS }]);
  });

  test("low: a requeue keeps what it carries (the latency fields, the debounce delay and mark) on the low queue", async () => {
    const AT = "2026-12-08T10:00:00.000Z";
    const MARK = "2026-12-08T10:11:12.123456Z";
    sends.length = 0;
    const deps = lowPriorityDeps(env, base, "low", send);
    await deps.requeue!("k3", AT);
    await deps.requeue!("k4", undefined, true);
    await deps.requeue!("k5", AT, undefined, { delaySeconds: 240, debouncedAt: MARK });
    await deps.requeue!("k6", undefined, true, { debouncedAt: MARK });
    expect(sends).toEqual([
      { QueueUrl: LOW, MessageBody: JSON.stringify({ reconcile: { key: "k3", requeued: true, oldest_event_time: AT } }), DelaySeconds: BUSY_REQUEUE_DELAY_SECONDS },
      { QueueUrl: LOW, MessageBody: JSON.stringify({ reconcile: { key: "k4", requeued: true, no_uploads: true } }), DelaySeconds: BUSY_REQUEUE_DELAY_SECONDS },
      { QueueUrl: LOW, MessageBody: JSON.stringify({ reconcile: { key: "k5", requeued: true, oldest_event_time: AT, debounced_at: MARK } }), DelaySeconds: 240 },
      { QueueUrl: LOW, MessageBody: JSON.stringify({ reconcile: { key: "k6", requeued: true, no_uploads: true, debounced_at: MARK } }), DelaySeconds: BUSY_REQUEUE_DELAY_SECONDS },
    ]);
  });

  test("invocationDeps applies the lane: live by default", () => {
    const rt = { env: { lowPriorityQueueUrl: LOW, region: "us-east-1" }, deps: base } as unknown as Runtime;
    expect(invocationDeps(rt).lowPriority).toBeDefined();
    expect(invocationDeps(rt, undefined, Date.now, "low").lowPriority).toBeUndefined();
    expect(invocationDeps(rt, undefined, Date.now, "low").requeue).not.toBe(base.requeue);
    const off = { env: { region: "us-east-1" }, deps: base } as unknown as Runtime;
    expect(invocationDeps(off)).toBe(base);
  });
});
