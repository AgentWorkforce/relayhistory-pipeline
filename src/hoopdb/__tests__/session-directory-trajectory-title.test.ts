/**
 * The session directory keeps the latest non-null task title (session-directory-events.ts), so the projection's
 * title rule decides WHICH title a session shows, not only its length. These tests drive delivery records through the
 * calls readCanonicalScope makes (projectEventRows, then directoryEventsFromProjection over the canonical rows with
 * their index fingerprints) and pin the directory's title and its winning event.
 */
import { describe, expect, test } from "bun:test";
import { directoryEventsFromProjection } from "../session-directory-events.ts";
import { projectEventRows } from "../../session-read-api/canonical-projection.ts";
import {
  parseRelayhistoryRecord,
  type RelayhistoryStreamRecord,
} from "../../../packages/pipeline/src/lib/pipeline/relayhistory-transform.ts";

const scope = { orgId: "org-a", workspaceId: "workspace-a", harness: "claude", sessionId: "session-a" };
const identity = { sessionId: scope.sessionId, machineId: "machine-a", userId: "user-a" };
const T = 1_794_182_400_000;

const record = (id: string, kind: string, atSeconds: number, payload: Record<string, unknown>): RelayhistoryStreamRecord =>
  parseRelayhistoryRecord(JSON.stringify({
    kind, origin_id: "origin-a", record_id: id, revision: "1", operation: "upsert",
    received_at: "2026-11-09T00:00:00Z",
    payload: { source: "claude", session_id: "session-a", ts_ms: T + atSeconds * 1000, ...payload },
  }));

function directory(records: RelayhistoryStreamRecord[]) {
  const projected = projectEventRows(records, scope, identity, 1);
  if ("error" in projected) throw projected.error;
  return directoryEventsFromProjection(
    projected.events.map(({ row, indexRow }) => ({ ...row, _index_fingerprint: indexRow.fingerprint })),
  );
}

/** The winning title event's kind and delivery record id (event ids are `<projected machine>:<record id>`). */
const winner = (result: ReturnType<typeof directory>) =>
  result.taskTitleEvent ? [result.taskTitleEvent.kind, result.taskTitleEvent.event_id.split(":").at(-1)] : null;

describe("session directory title with trajectory records", () => {
  test("a long latest trajectory title wins, cut to 200 code points, instead of failing the whole session", () => {
    // Before the cap this title reached the directory uncapped and the builder threw
    // directory_event_metadata_invalid, so the session got no directory metadata at all.
    const long = "Ship ".repeat(20) + "🙂".repeat(300);
    const result = directory([
      record("h", "history", 0, { prompt: "start", task_title: "Earlier title" }),
      record("t", "trajectory", 10, { task_description: "plan", task_title: long }),
    ]);
    expect(result.taskTitle).toBe([...long].slice(0, 200).join(""));
    expect([...(result.taskTitle as string)].length).toBe(200);
    expect(winner(result)).toEqual(["trajectory", "t"]);
  });

  test("a trajectory title that becomes null lets the earlier title win", () => {
    for (const nulled of [{ goal: "Fix it" }, ["Fix it"], 42, true, "   "]) {
      const result = directory([
        record("h", "history", 0, { prompt: "start", task_title: "Fix the billing cache" }),
        record("t", "trajectory", 10, { task_description: "plan", task_title: nulled }),
      ]);
      expect(result.taskTitle).toBe("Fix the billing cache");
      expect(winner(result)).toEqual(["history", "h"]);
    }
  });

  test("a later title that is blank within its first 200 code points keeps the earlier title and its locator", () => {
    for (const kind of ["trajectory", "history", "session_event"]) {
      const result = directory([
        record("h", "history", 0, { prompt: "start", task_title: "Fix the billing cache" }),
        record("t", kind, 10, { task_description: "plan", prompt: "later", role: "user", text: "later", task_title: " ".repeat(200) + "x" }),
      ]);
      expect(result.taskTitle).toBe("Fix the billing cache");
      expect(winner(result)).toEqual(["history", "h"]);
    }
  });

  test("an earlier trajectory's real title wins over a later trajectory's object title", () => {
    const result = directory([
      record("t1", "trajectory", 0, { task_description: "first", task_title: "Real trajectory title" }),
      record("t2", "trajectory", 10, { task_description: "second", task_title: { title: "not a title" } }),
    ]);
    expect(result.taskTitle).toBe("Real trajectory title");
    expect(winner(result)).toEqual(["trajectory", "t1"]);
  });

  test("a session whose only title is a non-string trajectory title has no title", () => {
    const result = directory([
      record("h", "history", 0, { prompt: "start" }),
      record("t", "trajectory", 10, { task_description: "plan", task_title: 7 }),
    ]);
    expect(result.taskTitle).toBeNull();
    expect(result.taskTitleEvent).toBeNull();
  });
});
