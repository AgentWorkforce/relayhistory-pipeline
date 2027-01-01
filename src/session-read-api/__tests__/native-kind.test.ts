import { expect, test } from "bun:test";
import { knownNativeKind, nativeKindOf, withNativeKind } from "../native-kind.ts";
import { projectEventRows } from "../canonical-projection.ts";
import { canonicalEventPage } from "../canonical-events.ts";
import { eventRowFromIndex } from "../owner-buffered.ts";
import { shapeRow } from "../page.ts";
import { parseRelayhistoryRecord } from "../../../packages/pipeline/src/lib/pipeline/relayhistory-transform.ts";

const kinds = ["text", "thinking", "tool_use", "tool_result"] as const;
const scope = { orgId: "org-a", workspaceId: "workspace-a", harness: "claude", sessionId: "session-a" };
function projected() {
  const records = kinds.map((kind, i) => parseRelayhistoryRecord(JSON.stringify({
    kind: "session_event", origin_id: "origin-a", record_id: `block-${i}`, revision: "1",
    operation: "upsert", received_at: "2026-11-09T00:00:00Z",
    payload: { source: "claude", session_id: "physical-a", ts_ms: 1794182400000 + i,
      role: "assistant", kind, text: `Synthetic block ${i}` },
  })));
  const result = projectEventRows(records, scope,
    { sessionId: scope.sessionId, machineId: "machine-a", userId: "user-a" }, 1);
  if ("error" in result) throw result.error;
  return result.events;
}

test("only explicit allowed session-event payload kinds survive; malformed or legacy rows stay absent", () => {
  for (const kind of kinds) {
    expect(knownNativeKind(kind)).toBe(kind);
    expect(nativeKindOf({ kind: "session_event", record: { payload: { kind } } })).toBe(kind);
  }
  for (const raw of [
    null, [], {}, { kind: "session_event" }, { kind: "session_event", record: null },
    { kind: "session_event", record: [] }, { kind: "session_event", record: { payload: [] } },
    { kind: "session_event", record: { payload: null } },
    { kind: "session_event", record: { payload: {} } },
    ...["message", "reasoning", "", 1, {}, ["thinking"]].map(kind =>
      ({ kind: "session_event", record: { payload: { kind } } })),
    ...["history", "tool_call", "message"].map(kind =>
      ({ kind, record: { payload: { kind: "thinking" } } })),
  ]) {
    expect(nativeKindOf(raw)).toBeUndefined();
    const original = { type: "assistant", content: "thinking is ordinary text" };
    expect(withNativeKind(original, raw)).toBe(original);
  }
});

test("metadata survives index conversion without changing role, identity, content, time or count", () => {
  const events = projected();
  expect(events).toHaveLength(4);
  for (const [i, { row, indexRow }] of events.entries()) {
    const legacy = eventRowFromIndex(indexRow);
    expect(legacy).not.toHaveProperty("native_kind");
    const shaped = shapeRow(withNativeKind(legacy, row));
    expect(shaped.nativeKind).toBe(kinds[i]);
    const { nativeKind, ...unchanged } = shaped;
    expect(unchanged).toEqual(shapeRow(legacy));
    expect(row.type).toBe("assistant");
    expect(indexRow).not.toHaveProperty("native_kind");
    expect(indexRow).not.toHaveProperty("nativeKind");
  }
});

test("historical canonical raw rows recover native kind at read time with no rewritten index", async () => {
  const events = projected();
  const page = await canonicalEventPage({
    source: async () => ({ exists: true, generation: "a".repeat(64), legacyCoverage: null,
      rows: events.map(({ row }) => ({ table: "convergence_events", row })) }),
  }, { erased: async () => new Set() }, {
    ...scope, source: scope.harness, order: "asc", limit: 100, maxContent: 100000,
  });
  expect(page.events.map(event => event.nativeKind)).toEqual([...kinds]);
  expect(page.events.map(event => event.eventId)).toEqual(events.map(({ row }) => String(row.event_id)));
  expect(page.events.map(event => event.content)).toEqual(events.map(({ row }) => row.content));
  expect(page.events.every(event => event.actorRole === "assistant" && event.type === "assistant")).toBe(true);
  expect(page.nextCursor).toBeNull();
});

test("shaping never publishes native metadata for another coarse kind or an unknown value", () => {
  const { row, indexRow } = projected()[0]!;
  const base = withNativeKind(eventRowFromIndex(indexRow), row);
  expect(shapeRow({ ...base, kind: "tool_call" })).not.toHaveProperty("nativeKind");
  expect(shapeRow({ ...base, native_kind: "unknown" as never })).not.toHaveProperty("nativeKind");
});
