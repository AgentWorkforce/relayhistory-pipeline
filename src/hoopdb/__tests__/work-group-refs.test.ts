import { describe, expect, test } from "bun:test";
import {
  extractWorkGroupRefs,
  WORK_GROUP_REFS_MAX,
  WORK_GROUP_REFS_PER_KIND,
  WORK_GROUP_REFS_SCAN_CHARS,
  WorkGroupRefsBuilder,
  workGroupRefsFromProjection,
} from "../work-group-refs.ts";

const TASK = "0b9c2f5e-7a41-4c3d-9e8f-1a2b3c4d5e6f";
const row = (eventId: string, content: unknown, ts = "2026-12-01T00:00:00.000001Z", extra: Record<string, unknown> = {}) => ({
  machine_id: "m1",
  event_id: eventId,
  source: "grok-bot",
  session_id: "s1",
  kind: "session_event",
  ts,
  content,
  _index_fingerprint: "s3" + "a".repeat(14),
  ...extra,
});

describe("extractWorkGroupRefs", () => {
  test("takes labelled task UUIDs, pull request URLs and owner/repo#n references, normalised and sorted", () => {
    expect(extractWorkGroupRefs(
      `Task ${TASK.toUpperCase()} landed in https://github.com/Example-Org/Widget.git/pull/42 and example-org/widget#42; ` +
        `see {"task_id":"${TASK}"} and other-org/thing#7.`,
    )).toEqual([
      { kind: "pr", value: "example-org/widget#42" },
      { kind: "pr", value: "other-org/thing#7" },
      { kind: "task", value: TASK },
    ]);
  });

  test("ignores unlabelled UUIDs, bare repo#n, issue URLs, paths and longer identifiers", () => {
    expect(extractWorkGroupRefs(
      `id ${TASK}; cloud#7182; https://github.com/o/r/issues/3; src/lib/x.ts#12; a/b#0; ` +
        `https://github.com/o/r/pull/12345678901; task ${TASK}0; x@o/r#5; o/r#5abc`,
    )).toEqual([]);
  });

  test("scans a bounded prefix of the content", () => {
    const content = "x".repeat(WORK_GROUP_REFS_SCAN_CHARS) + " o/r#1";
    expect(extractWorkGroupRefs(content)).toEqual([]);
    expect(extractWorkGroupRefs("o/r#1 " + content)).toEqual([{ kind: "pr", value: "o/r#1" }]);
  });
});

describe("WorkGroupRefsBuilder", () => {
  const rows = [
    row("e3", "follow up on o/r#1", "2026-12-01T00:00:03.000000Z"),
    row("e1", `task ${TASK}: open o/r#1`, "2026-12-01T00:00:01.000000Z"),
    row("e2", "nothing here", "2026-12-01T00:00:02.000000Z"),
    row("e4", "o/r#2", "2026-12-01T00:00:04.000000Z"),
  ];

  test("each reference cites its earliest event, whatever the arrival order", () => {
    const expected = workGroupRefsFromProjection(rows);
    expect(expected.map((ref) => [ref.kind, ref.value, ref.event.event_id])).toEqual([
      ["pr", "o/r#1", "e1"],
      ["pr", "o/r#2", "e4"],
      ["task", TASK, "e1"],
    ]);
    expect(expected[0]!.event).toEqual({
      session_id: "s1", event_id: "e1", machine_id: "m1", kind: "session_event", source: "grok-bot",
      ts: "2026-12-01T00:00:01.000000Z", fingerprint: "s3" + "a".repeat(14),
    });
    for (const order of [[3, 2, 1, 0], [1, 3, 0, 2], [2, 0, 3, 1]]) {
      const builder = new WorkGroupRefsBuilder();
      for (const i of order) builder.add(rows[i]!, i);
      expect(builder.finish()).toEqual(expected);
    }
  });

  test("repeats add nothing, and a row without usable content or locator names nothing", () => {
    expect(workGroupRefsFromProjection([
      rows[1]!, rows[1]!,
      row("e5", 42),
      row("e6", "o/r#9", "not a time"),
      row("e7", "o/r#9", "2026-12-01T00:00:07.000000Z", { _index_fingerprint: "bad" }),
      row("e8", "o/r#9", "2026-12-01T00:00:08.000000Z", { event_id: "bad\u0001id" }),
      row("e9", "o/r#9", "12345-12-01T00:00:08.000000Z"),
    ]).map((ref) => ref.value)).toEqual(["o/r#1", TASK]);
  });

  test("keeps each kind's smallest keys past its share, independent of arrival order", () => {
    const many = Array.from({ length: WORK_GROUP_REFS_PER_KIND.pr + 20 }, (_, i) =>
      row(`e${i}`, `o/r#${i + 1}`, `2026-12-01T00:00:${String(i % 60).padStart(2, "0")}.000000Z`));
    const forward = workGroupRefsFromProjection(many);
    const reversed = new WorkGroupRefsBuilder();
    for (let i = many.length - 1; i >= 0; i--) reversed.add(many[i]!, i);
    expect(forward).toHaveLength(WORK_GROUP_REFS_PER_KIND.pr);
    expect(reversed.finish()).toEqual(forward);
    const keys = many.map((_, i) => `pr\u0000o/r#${i + 1}`).sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
    expect(forward.map((ref) => `${ref.kind}\u0000${ref.value}`)).toEqual(keys.slice(0, WORK_GROUP_REFS_PER_KIND.pr));
  });

  test("finish ends the builder", () => {
    const builder = new WorkGroupRefsBuilder();
    builder.finish();
    expect(() => builder.add(rows[0]!)).toThrow("work_group_refs_builder_finished");
    expect(() => builder.finish()).toThrow("work_group_refs_builder_finished");
  });
});

describe("relay references", () => {
  const MSG = "260772778702946304";
  const REPLY = "260789092528046080";

  test("injected headers give the sender and message id; replies and send results give message ids", () => {
    expect(extractWorkGroupRefs(
      `[Agent Relay native input — from @Coordinator-Bot (coordinator-bot@machine-a) to @coder · message ${MSG} · ref e2fb8f945317]\n` +
        `Please review example-org/widget#42.`,
    )).toEqual([
      { kind: "pr", value: "example-org/widget#42" },
      { kind: "relay_from", value: "coordinator-bot" },
      { kind: "relay_msg", value: MSG },
    ]);
    expect(extractWorkGroupRefs("[via Agent Relay — spawned as @coder (coder@m) · from @lead-agent · ref 33b042c84172]"))
      .toEqual([{ kind: "relay_from", value: "lead-agent" }]);
    expect(extractWorkGroupRefs(`agent-relay-probe send --address lead@m --reply-to ${REPLY} --body 'done'`))
      .toEqual([{ kind: "relay_msg", value: REPLY }]);
    expect(extractWorkGroupRefs(`curl --unix-socket /run/relay.sock ... {"ok":true,"data":{"message_id":"${MSG}"}}`))
      .toEqual([{ kind: "relay_msg", value: MSG }]);
  });

  test("ignores ids outside Relay context and names outside a header", () => {
    expect(extractWorkGroupRefs(`{"message_id":"${MSG}"} from @someone message ${MSG}`)).toEqual([]);
    expect(extractWorkGroupRefs("[Agent Relay — from @x · message 123]")).toEqual([{ kind: "relay_from", value: "x" }]);
    expect(extractWorkGroupRefs(`--reply-to ${MSG}0000`)).toEqual([]);
  });

  test("each kind keeps its own share, so relay traffic never pushes out task or pull-request references", () => {
    const rows = [
      row("t", `task ${TASK}`, "2026-12-01T00:00:00.000000Z"),
      row("p", "o/r#1", "2026-12-01T00:00:00.000000Z"),
      ...Array.from({ length: WORK_GROUP_REFS_PER_KIND.relay_msg + 10 }, (_, i) =>
        row(`m${i}`, `--reply-to ${String(100_000_000_000_000_000n + BigInt(i))}`, "2026-12-01T00:00:01.000000Z")),
    ];
    const refs = workGroupRefsFromProjection(rows);
    expect(refs.filter((ref) => ref.kind === "relay_msg")).toHaveLength(WORK_GROUP_REFS_PER_KIND.relay_msg);
    expect(refs.find((ref) => ref.kind === "task")?.value).toBe(TASK);
    expect(refs.find((ref) => ref.kind === "pr")?.value).toBe("o/r#1");
    const reversed = new WorkGroupRefsBuilder();
    for (let i = rows.length - 1; i >= 0; i--) reversed.add(rows[i]!, i);
    expect(reversed.finish()).toEqual(refs);
    expect(Object.values(WORK_GROUP_REFS_PER_KIND).reduce((a, b) => a + b, 0)).toBe(WORK_GROUP_REFS_MAX);
  });
});
