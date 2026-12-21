import { afterEach, describe, expect, spyOn, test } from "bun:test";
import type { WorkerOptions } from "../../shared/worker.ts";
import {
  explicitSpawnGroups,
  explicitTaskTitleGroups,
  produceWorkGroupsOnce,
  REF_ROWS_SQL,
  attachRelaySenders,
  isoWeek,
  relayThreadGroups,
  sqlWorkGroupsProducerStore,
  spawnSnapshot,
  suggestedRefGroups,
  WORK_GROUPS_MAX_REF_ROWS,
  WORK_GROUPS_MAX_SPAWN_ROWS,
  WORK_GROUPS_MAX_WORKSPACES,
  workGroupsProducerOnceTick,
  workGroupsProducerTick,
  workGroupsSnapshot,
  type RefRow,
  type SpawnRow,
  type TaskRow,
  type WorkGroupsProducerStore,
} from "../producer.ts";
import {
  workGroupsProducerConfig,
  workGroupsProducerEnabled,
  workGroupsProducerRunOnce,
  WORK_GROUPS_PRODUCER_DEFAULT_INTERVAL_SECONDS,
  WORK_GROUPS_PRODUCER_RUN_ONCE,
} from "../config.ts";
import { workGroupsProducerMain } from "../main.ts";
import { log } from "../../shared/log.ts";
import type { WorkGroupsPage } from "../../shared/work-groups/index.ts";

afterEach(() => { (log.warn as { mockRestore?: () => void }).mockRestore?.(); });

const at = "2026-12-06T12:00:00.000Z";
const row = (parent: string, child: string, over: Partial<SpawnRow> = {}): SpawnRow => ({
  orgId: "org-a",
  workspaceId: "ws-a",
  source: "codex",
  relationshipUid: `${parent}-${child}`,
  parentSessionId: parent,
  childSessionId: child,
  relationshipKind: "subagent",
  evidenceKind: "tool_use",
  evidenceEventId: `event-${parent}-${child}`,
  evidenceObservedAt: at,
  parentDisplayName: `Agent ${parent}`,
  parentRegistrationName: null,
  parentRegistrationRef: null,
  parentState: "active",
  childDisplayName: `Agent ${child}`,
  childRegistrationName: null,
  childRegistrationRef: null,
  childState: "done",
  ...over,
});
const task = (sessionId: string, taskTitle: string | null, n: number, over: Partial<TaskRow> = {}): TaskRow => ({
  orgId: "org-a",
  workspaceId: "ws-a",
  source: "codex",
  sessionId,
  eventId: `task-event-${n}`,
  observedAt: `2026-12-06T12:${String(n).padStart(2, "0")}:00.000Z`,
  taskTitle,
  displayName: `Agent ${sessionId}`,
  state: "active",
  ...over,
});

describe("explicit spawn-tree groups", () => {
  test("a clean rooted tree becomes one schema-valid explicit group with attributable membership and edges", () => {
    const rows = [row("root", "child-1"), row("child-1", "child-2")];
    const page = spawnSnapshot("ws-a", rows, new Date(at), "snapshot-1");
    expect(page).toMatchObject({
      contract: "session-intel-work-groups/1",
      workspace: "ws-a",
      snapshotId: "snapshot-1",
      asOf: at,
      sourceCoverage: [{ source: "codex", status: "complete", through: at }],
      nextCursor: null,
    });
    expect(page.groups).toHaveLength(1);
    const group = page.groups[0]!;
    expect(group.id).toMatch(/^wg_explicit_spawn_[0-9a-f]{32}$/u);
    expect(group).toMatchObject({
      kind: "explicit",
      summary: null,
      state: "unknown",
      memberCount: 3,
      ownerSessions: [{ source: "codex", sessionId: "root" }],
      outcome: { state: "unknown", reason: null, evidence: [] },
      decisions: [],
      pullRequests: [],
    });
    expect(group.members.map((member) => [member.session.sessionId, member.role, member.lifecycle, member.registrationRef]))
      .toEqual([
        ["child-1", "contributor", "running", null],
        ["child-2", "contributor", "ended", null],
        ["root", "owner", "running", null],
      ]);
    expect(group.members.every((member) => member.membershipEvidence.length === 1)).toBe(true);
    expect(group.edges.map((edge) => [edge.kind, edge.from.sessionId, edge.to?.sessionId, edge.evidence[0]?.eventId]))
      .toEqual([
        ["spawn", "child-1", "child-2", "event-child-1-child-2"],
        ["spawn", "root", "child-1", "event-root-child-1"],
      ]);
  });

  test("cycles, a shared child, duplicate parallel edges and cross-tenant rows fail closed", () => {
    expect(explicitSpawnGroups([row("a", "b"), row("b", "a")])).toEqual([]);
    expect(explicitSpawnGroups([row("a", "c"), row("b", "c")])).toEqual([]);
    expect(explicitSpawnGroups([row("a", "b"), row("a", "b", { relationshipUid: "second" })])).toEqual([]);
    expect(() => explicitSpawnGroups([row("a", "b"), row("b", "c", { workspaceId: "ws-b" })]))
      .toThrow("work_groups_cross_tenant_candidate");
  });

  test("IDs use the root event anchor and stay stable under row order, metadata and later membership", () => {
    const first = explicitSpawnGroups([row("z", "z-child"), row("a", "a-child")]);
    const second = explicitSpawnGroups([
      row("a", "a-child", { childDisplayName: "Renamed" }),
      row("z", "z-child"),
    ]);
    expect(first.map((group) => group.id)).toEqual(second.map((group) => group.id));
    expect(first.map((group) => group.id)).toEqual([...first.map((group) => group.id)].sort());
    const oneChild = explicitSpawnGroups([row("root", "first")])[0]!;
    const laterChild = explicitSpawnGroups([
      row("root", "first"),
      row("root", "later", { evidenceObservedAt: "2026-12-06T12:01:00.000Z" }),
    ])[0]!;
    expect(laterChild.id).toBe(oneChild.id);
  });

  test("registration identity overrides the directory label and carries only the opaque immutable id", () => {
    const group = explicitSpawnGroups([row("root", "child", {
      parentRegistrationName: "relay-root",
      parentRegistrationRef: "agent_root-1",
      childRegistrationName: "relay-child",
      childRegistrationRef: "agent_child-2",
    })])[0]!;
    expect(group.members.map((member) => [member.session.sessionId, member.displayName, member.registrationRef]))
      .toEqual([
        ["child", "relay-child", "agent_child-2"],
        ["root", "relay-root", "agent_root-1"],
      ]);
  });

  test("partial, address-shaped and contradictory registration identities fail closed", () => {
    expect(() => explicitSpawnGroups([row("root", "child", { parentRegistrationName: "relay-root" })]))
      .toThrow("work_groups_candidate_invalid");
    expect(() => explicitSpawnGroups([row("root", "child", { childRegistrationRef: "agent_child" })]))
      .toThrow("work_groups_candidate_invalid");
    expect(() => explicitSpawnGroups([
      row("root", "child-a", { parentRegistrationName: "relay-root", parentRegistrationRef: "agent_root" }),
      row("root", "child-b", { parentRegistrationName: "renamed", parentRegistrationRef: "agent_root" }),
    ])).toThrow("work_groups_candidate_invalid");
  });
});

describe("explicit task-title groups", () => {
  test("two current exact declarations become a schema-valid group with their real event evidence", () => {
    const page = workGroupsSnapshot("ws-a", [], [
      task("session-a", "Ship work groups", 1),
      task("session-b", "Ship work groups", 2, { source: "claude" }),
      task("singleton", "Other work", 3),
    ], new Date(at), "task-snapshot");
    expect(page.sourceCoverage.map((entry) => entry.source)).toEqual(["claude", "codex"]);
    expect(page.groups).toHaveLength(1);
    expect(page.groups[0]).toMatchObject({
      id: expect.stringMatching(/^wg_explicit_task_[0-9a-f]{32}$/u),
      kind: "explicit",
      summary: "Ship work groups",
      memberCount: 2,
      ownerSessions: [],
      edges: [],
      members: [
        { session: { source: "claude", sessionId: "session-b" }, role: "unknown", displayName: "Agent session-b",
          membershipEvidence: [{ eventId: "task-event-2", kind: "declaration" }] },
        { session: { source: "codex", sessionId: "session-a" }, role: "unknown", displayName: "Agent session-a",
          membershipEvidence: [{ eventId: "task-event-1", kind: "declaration" }] },
      ],
    });
  });

  test("uses each session's latest non-null declaration and keeps ids stable under row order and membership growth", () => {
    const initial = explicitTaskTitleGroups([
      task("a", "Shared", 1), task("b", "Shared", 2), task("a", null, 3),
    ])[0]!;
    const changed = explicitTaskTitleGroups([
      task("c", "Shared", 5), task("b", "Shared", 2), task("a", null, 3), task("a", "Shared", 1),
    ])[0]!;
    expect(changed.id).toBe(initial.id);
    expect(changed.members.map((member) => member.session.sessionId)).toEqual(["a", "b", "c"]);

    expect(explicitTaskTitleGroups([
      task("a", "Old", 1), task("b", "Old", 2),
      task("a", "New", 4), task("b", "New", 5),
    ]).map((group) => group.summary)).toEqual(["New"]);
  });

  test("singletons and case-different titles stay separate; cross-tenant input fails closed", () => {
    expect(explicitTaskTitleGroups([task("a", "Shared", 1), task("b", "shared", 2)])).toEqual([]);
    expect(() => explicitTaskTitleGroups([
      task("a", "Shared", 1), task("b", "Shared", 2, { workspaceId: "ws-b" }),
    ])).toThrow("work_groups_cross_tenant_candidate");
  });
});

describe("producer gating and isolation", () => {
  test("the SQL adapter rejects an entirely mis-scoped tenant result", async () => {
    const db = { query: async <R>() => ({ rows: [{
      org_id: "org-other", workspace_id: "ws-other", source: "codex", relationship_uid: "rel-1",
      parent_session_id: "parent", child_session_id: "child", relationship_kind: "spawn",
      evidence_kind: "tool_use", evidence_event_id: "event-1", evidence_observed_at: at,
      parent_display_name: null, parent_registration_name: null, parent_registration_ref: null, parent_state: null,
      child_display_name: null, child_registration_name: null, child_registration_ref: null, child_state: null,
    }] as R[] }) };
    await expect(sqlWorkGroupsProducerStore(db).spawnRows("org-a", "ws-a", 2))
      .rejects.toThrow("work_groups_cross_tenant_candidate");
  });

  test("the workspace adapter binds and validates the composite keyset cursor", async () => {
    let params: unknown[] | undefined;
    const adapter = sqlWorkGroupsProducerStore({ query: async <R>(_sql: string, values?: unknown[]) => {
      params = values;
      return { rows: [
        { org_id: "org-a", workspace_id: "ws-b" },
        { org_id: "org-b", workspace_id: "ws-a" },
      ] as R[] };
    } });
    expect(await adapter.workspaces(new Set(["ws-a", "ws-b"]), { orgId: "org-a", workspaceId: "ws-a" }, 3))
      .toEqual([{ orgId: "org-a", workspaceId: "ws-b" }, { orgId: "org-b", workspaceId: "ws-a" }]);
    expect(params).toEqual([["ws-a", "ws-b"], "org-a", "ws-a", 3]);

    const invalid = (rows: unknown[]) => sqlWorkGroupsProducerStore({ query: async <R>() => ({ rows: rows as R[] }) })
      .workspaces(new Set(["ws-a", "ws-b"]), { orgId: "org-a", workspaceId: "ws-a" }, 3);
    await expect(invalid([{ org_id: "org-a", workspace_id: "ws-a" }]))
      .rejects.toThrow("work_groups_workspace_page_invalid");
    await expect(invalid([{ org_id: "org-a", workspace_id: "ws-z" }]))
      .rejects.toThrow("work_groups_workspace_page_invalid");
  });

  test("an address is refused at the adapter and a half registration identity at grouping", async () => {
    const candidate = (over: Record<string, unknown>) => ({ query: async <R>() => ({ rows: [{
      org_id: "org-a", workspace_id: "ws-a", source: "codex", relationship_uid: "rel-1",
      parent_session_id: "parent", child_session_id: "child", relationship_kind: "spawn",
      evidence_kind: "tool_use", evidence_event_id: "event-1", evidence_observed_at: at,
      parent_display_name: null, parent_registration_name: "relay-parent", parent_registration_ref: "agent_parent",
      parent_state: null, child_display_name: null, child_registration_name: null, child_registration_ref: null,
      child_state: null, ...over,
    }] as R[] }) });
    await expect(sqlWorkGroupsProducerStore(candidate({ parent_registration_ref: "relay-parent@machine" }))
      .spawnRows("org-a", "ws-a", 2)).rejects.toThrow("work_groups_candidate_invalid");
    await expect(sqlWorkGroupsProducerStore(candidate({ parent_registration_name: "relay-parent@machine" }))
      .spawnRows("org-a", "ws-a", 2)).rejects.toThrow("work_groups_candidate_invalid");
    await expect(sqlWorkGroupsProducerStore(candidate({ parent_registration_name: "relay_parent" }))
      .spawnRows("org-a", "ws-a", 2)).rejects.toThrow("work_groups_candidate_invalid");
    await expect(sqlWorkGroupsProducerStore(candidate({ parent_registration_ref: null }))
      .spawnRows("org-a", "ws-a", 2)).resolves.toHaveLength(1);
    const half = await sqlWorkGroupsProducerStore(candidate({ parent_registration_ref: null }))
      .spawnRows("org-a", "ws-a", 2);
    expect(() => explicitSpawnGroups(half)).toThrow("work_groups_candidate_invalid");
  });

  test("the task reader preserves tenant, event evidence and agent metadata and rejects cross-tenant rows", async () => {
    const supplementaryEventId = "🚀".repeat(1_500);
    const candidate = (workspaceId: string) => ({ query: async <R>() => ({ rows: [{
      org_id: "org-a", workspace_id: workspaceId, source: "codex", session_id: "session-a",
      evidence_event_id: supplementaryEventId, evidence_observed_at: at, task_title: "Shared",
      display_name: "relay-agent", state: "active",
    }] as R[] }) });
    await expect(sqlWorkGroupsProducerStore(candidate("ws-other")).taskRows("org-a", "ws-a", 2))
      .rejects.toThrow("work_groups_cross_tenant_candidate");
    await expect(sqlWorkGroupsProducerStore(candidate("ws-a")).taskRows("org-a", "ws-a", 2))
      .resolves.toEqual([{
        orgId: "org-a", workspaceId: "ws-a", source: "codex", sessionId: "session-a",
        eventId: supplementaryEventId, observedAt: at, taskTitle: "Shared", displayName: "relay-agent", state: "active",
      }]);
  });

  test("task-title validation counts Unicode code points and an invalid title cannot fail the workspace tick", async () => {
    const warn = spyOn(log, "warn").mockImplementation(() => {});
    const supplementary = "\u{1f680}".repeat(150);
    expect(supplementary.length).toBe(300);
    expect([...supplementary]).toHaveLength(150);
    const candidates = [{
      org_id: "org-a", workspace_id: "ws-a", source: "codex", session_id: "unicode",
      evidence_event_id: "unicode-event", evidence_observed_at: at, task_title: supplementary,
      display_name: "Unicode agent", state: "active",
    }, {
      org_id: "org-a", workspace_id: "ws-a", source: "codex", session_id: "invalid-a",
      evidence_event_id: "invalid-event-a", evidence_observed_at: at, task_title: "x".repeat(201),
      display_name: "Invalid A", state: "active",
    }, {
      org_id: "org-a", workspace_id: "ws-a", source: "codex", session_id: "shared-a",
      evidence_event_id: "shared-event-a", evidence_observed_at: at, task_title: "Unrelated shared task",
      display_name: "Shared A", state: "active",
    }, {
      org_id: "org-a", workspace_id: "ws-a", source: "claude", session_id: "shared-b",
      evidence_event_id: "shared-event-b", evidence_observed_at: at, task_title: "Unrelated shared task",
      display_name: "Shared B", state: "active",
    }];
    const adapter = sqlWorkGroupsProducerStore({ query: async <R>() => ({ rows: candidates as R[] }) });
    const parsed = await adapter.taskRows("org-a", "ws-a", 10);
    expect(parsed.find((candidate) => candidate.sessionId === "unicode")?.taskTitle).toBe(supplementary);
    expect(parsed.find((candidate) => candidate.sessionId === "invalid-a")?.taskTitle).toBeNull();

    warn.mockClear();
    const published: WorkGroupsPage[] = [];
    const store: WorkGroupsProducerStore = {
      controls: { read: async () => new Map([["work_groups", true]]) },
      workspaces: async () => [{ orgId: "org-a", workspaceId: "ws-a" }],
      spawnRows: async () => [],
      taskRows: async () => adapter.taskRows("org-a", "ws-a", 10),
      publish: async (_org, _workspace, page) => { published.push(page); },
    };
    expect(await produceWorkGroupsOnce(store, "*", new Date(at))).toMatchObject({ published: 1, groups: 1, failed: 0 });
    expect(published[0]?.groups.map((group) => group.summary)).toEqual(["Unrelated shared task"]);
    expect(warn.mock.calls.map(([message, fields]) => [message, (fields as Record<string, unknown>).reason]))
      .toEqual([["work groups producer task title skipped", "task_title_invalid"]]);
  });

  test("requires both the process flag and the per-workspace work_groups control", async () => {
    const published: Array<{ org: string; ws: string; groups: number }> = [];
    const readRows: string[] = [];
    const store: WorkGroupsProducerStore = {
      controls: { read: async (_org, ws) => new Map([["work_groups", ws === "on"]]) },
      workspaces: async () => [{ orgId: "org", workspaceId: "off" }, { orgId: "org", workspaceId: "on" }],
      spawnRows: async (org, ws) => { readRows.push(`${org}/${ws}`); return [row("a", "b", { orgId: org, workspaceId: ws })]; },
      taskRows: async () => [],
      publish: async (org, ws, page) => { published.push({ org, ws, groups: page.groups.length }); },
    };
    const stats = await produceWorkGroupsOnce(store, "*", new Date(at));
    expect(stats).toEqual({ workspaces: 2, controlledOff: 1, published: 1, groups: 1, truncated: 0, failed: 0 });
    expect(readRows).toEqual(["org/on"]);
    expect(published).toEqual([{ org: "org", ws: "on", groups: 1 }]);
  });

  test("one workspace failure does not block another workspace's frozen snapshot", async () => {
    const published: string[] = [];
    const store: WorkGroupsProducerStore = {
      controls: { read: async () => new Map([["work_groups", true]]) },
      workspaces: async () => [{ orgId: "org", workspaceId: "bad" }, { orgId: "org", workspaceId: "good" }],
      spawnRows: async (org, ws) => {
        if (ws === "bad") throw new Error("fixture failure");
        return [row("a", "b", { orgId: org, workspaceId: ws })];
      },
      taskRows: async () => [],
      publish: async (_org, ws) => { published.push(ws); },
    };
    expect(await produceWorkGroupsOnce(store, "*", new Date(at))).toMatchObject({ published: 1, failed: 1 });
    expect(published).toEqual(["good"]);
  });

  test("the side tick keyset-pages more than 1000 workspaces without skipping or unbounded work", async () => {
    const workspaces = Array.from({ length: 2_005 }, (_, index) => ({
      orgId: "org-a",
      workspaceId: `workspace-${String(index).padStart(4, "0")}`,
    }));
    const afters: Array<string | null> = [];
    const limits: number[] = [];
    const published: string[] = [];
    const store: WorkGroupsProducerStore = {
      controls: { read: async () => new Map([["work_groups", true]]) },
      workspaces: async (_allowed, after, limit) => {
        afters.push(after?.workspaceId ?? null);
        limits.push(limit);
        const start = after ? workspaces.findIndex((workspace) => workspace.workspaceId === after.workspaceId) + 1 : 0;
        return workspaces.slice(start, start + limit);
      },
      spawnRows: async () => [],
      taskRows: async () => [],
      publish: async (_org, workspace) => { published.push(workspace); },
    };
    const tick = workGroupsProducerTick(() => store, { intervalMs: 1, workspaces: "*" });
    await tick({} as never, new Date(0));
    await tick({} as never, new Date(1));
    await tick({} as never, new Date(2));

    expect(afters).toEqual([null, "workspace-0999", "workspace-1999"]);
    expect(limits).toEqual(Array(3).fill(WORK_GROUPS_MAX_WORKSPACES + 1));
    expect(published).toHaveLength(workspaces.length);
    expect(new Set(published).size).toBe(workspaces.length);
    expect(published).toEqual(workspaces.map((workspace) => workspace.workspaceId));
  });
});

describe("producer entry and configuration", () => {
  test("only exact true enables; interval and workspace allowlist are strict", () => {
    for (const value of [undefined, "", "1", "TRUE", " true", false])
      expect(workGroupsProducerEnabled({ WORK_GROUPS_PRODUCER_ENABLED: value })).toBe(false);
    expect(workGroupsProducerEnabled({ WORK_GROUPS_PRODUCER_ENABLED: "true" })).toBe(true);
    expect(workGroupsProducerConfig({})).toEqual({
      intervalMs: WORK_GROUPS_PRODUCER_DEFAULT_INTERVAL_SECONDS * 1_000,
      runOnce: false,
      workspaces: new Set(),
    });
    expect(workGroupsProducerConfig({ WORK_GROUPS_PRODUCER_INTERVAL_SECONDS: "5", READ_API_DIRECTORY_WORKSPACES: "a,b" }))
      .toEqual({ intervalMs: 5_000, runOnce: false, workspaces: new Set(["a", "b"]) });
    expect(() => workGroupsProducerConfig({ WORK_GROUPS_PRODUCER_INTERVAL_SECONDS: "0" })).toThrow("integer >= 1");
  });

  test("one-shot configuration is explicit, strict and names exactly one workspace", () => {
    for (const value of [undefined, "", "false"])
      expect(workGroupsProducerRunOnce({ [WORK_GROUPS_PRODUCER_RUN_ONCE]: value })).toBe(false);
    expect(workGroupsProducerRunOnce({ [WORK_GROUPS_PRODUCER_RUN_ONCE]: "true" })).toBe(true);
    for (const value of ["TRUE", "1", " true", false])
      expect(() => workGroupsProducerRunOnce({ [WORK_GROUPS_PRODUCER_RUN_ONCE]: value })).toThrow("must be unset");
    expect(workGroupsProducerConfig({
      [WORK_GROUPS_PRODUCER_RUN_ONCE]: "true",
      READ_API_DIRECTORY_WORKSPACES: "workspace-a",
    })).toEqual({
      intervalMs: WORK_GROUPS_PRODUCER_DEFAULT_INTERVAL_SECONDS * 1_000,
      runOnce: true,
      workspaces: new Set(["workspace-a"]),
    });
    for (const workspaces of [undefined, "", "*", "workspace-a,workspace-b"])
      expect(() => workGroupsProducerConfig({
        [WORK_GROUPS_PRODUCER_RUN_ONCE]: "true",
        READ_API_DIRECTORY_WORKSPACES: workspaces,
      })).toThrow("requires exactly one READ_API_DIRECTORY_WORKSPACES entry");
  });

  test("disabled opens no worker; enabled supplies a stage-free gated side tick", async () => {
    let idled = 0;
    let worker: WorkerOptions | undefined;
    const io = {
      idle: async () => { idled++; },
      runWorker: async (opts: WorkerOptions) => { worker = opts; },
    };
    expect(await workGroupsProducerMain({}, io)).toBe("disabled");
    expect([idled, worker]).toEqual([1, undefined]);
    expect(await workGroupsProducerMain({ WORK_GROUPS_PRODUCER_ENABLED: "true" }, io)).toBe("ran");
    expect(worker).toMatchObject({ service: "work-groups-producer", stages: [], ownLocker: true });
    expect(typeof worker?.tick).toBe("function");

    await expect(workGroupsProducerMain({ [WORK_GROUPS_PRODUCER_RUN_ONCE]: "true" }, io))
      .rejects.toThrow("requires WORK_GROUPS_PRODUCER_ENABLED=true");
    expect(idled).toBe(1);

    worker = undefined;
    expect(await workGroupsProducerMain({
      WORK_GROUPS_PRODUCER_ENABLED: "true",
      [WORK_GROUPS_PRODUCER_RUN_ONCE]: "true",
      READ_API_DIRECTORY_WORKSPACES: "workspace-a",
    }, io)).toBe("ran");
    expect(worker).toMatchObject({
      service: "work-groups-producer",
      stages: [],
      ownLocker: true,
      runOnce: true,
    });
    expect(typeof worker?.tick).toBe("function");
  });
});

describe("one-shot producer tick", () => {
  const oneShotStore = (over: Partial<WorkGroupsProducerStore> = {}) => {
    const published: WorkGroupsPage[] = [];
    const store: WorkGroupsProducerStore = {
      controls: { read: async () => new Map([["work_groups", true]]) },
      workspaces: async () => [{ orgId: "org-a", workspaceId: "workspace-a" }],
      spawnRows: async () => [row("root", "child", { workspaceId: "workspace-a" })],
      taskRows: async () => [],
      publish: async (_org, _workspace, page) => { published.push(page); },
      ...over,
    };
    return { store, published };
  };

  test("publishes one non-empty snapshot for the one explicit workspace and cannot repeat", async () => {
    const info = spyOn(log, "info").mockImplementation(() => {});
    const seen: Array<{ allowed: ReadonlySet<string> | "*"; limit: number }> = [];
    const { store, published } = oneShotStore({
      workspaces: async (allowed, _after, limit) => {
        seen.push({ allowed, limit });
        return [{ orgId: "org-a", workspaceId: "workspace-a" }];
      },
    });
    const tick = workGroupsProducerOnceTick(() => store, "workspace-a");
    await tick({} as never, new Date(at));
    expect(published).toHaveLength(1);
    expect(published[0]?.groups).toHaveLength(1);
    expect(seen).toHaveLength(1);
    expect(seen[0]?.allowed).toEqual(new Set(["workspace-a"]));
    expect(seen[0]?.limit).toBe(2);
    expect(info.mock.calls.at(-1)?.[1]).toMatchObject({ count: 1, mode: "once" });
    await expect(tick({} as never, new Date(at))).rejects.toThrow("work_groups_producer_once_repeated");
    info.mockRestore();
  });

  test("refuses zero or multiple census rows before any publish", async () => {
    for (const rows of [[], [
      { orgId: "org-a", workspaceId: "workspace-a" },
      { orgId: "org-a", workspaceId: "workspace-b" },
    ]]) {
      const { store, published } = oneShotStore({ workspaces: async () => rows });
      await expect(workGroupsProducerOnceTick(() => store, "workspace-a")({} as never, new Date(at)))
        .rejects.toThrow("work_groups_producer_once_workspace_count");
      expect(published).toEqual([]);
    }
  });

  test("control-off, empty, truncated and failed candidates never qualify or publish", async () => {
    const warn = spyOn(log, "warn").mockImplementation(() => {});
    const cases: Partial<WorkGroupsProducerStore>[] = [
      { controls: { read: async () => new Map([["work_groups", false]]) } },
      { spawnRows: async () => [], taskRows: async () => [] },
      { spawnRows: async () => Array(WORK_GROUPS_MAX_SPAWN_ROWS + 1).fill(row("root", "child", { workspaceId: "workspace-a" })) },
      { spawnRows: async () => { throw new Error("synthetic failure"); } },
    ];
    for (const over of cases) {
      const { store, published } = oneShotStore(over);
      await expect(workGroupsProducerOnceTick(() => store, "workspace-a")({} as never, new Date(at)))
        .rejects.toThrow("work_groups_producer_once_unqualified");
      expect(published).toEqual([]);
    }
    warn.mockRestore();
  });
});

describe("reference tiers (WORK_GROUPS_REF_TIERS_ENABLED)", () => {
  const TASK_ID = "0b9c2f5e-7a41-4c3d-9e8f-1a2b3c4d5e6f";
  const ref = (source: string, sessionId: string, refKind: RefRow["refKind"], refValue: string, n: number,
    over: Partial<RefRow> = {}): RefRow => ({
    orgId: "org-a", workspaceId: "ws-a", source, sessionId, refKind, refValue,
    eventId: `ref-event-${sessionId}-${n}`, observedAt: `2026-12-06T12:${String(n).padStart(2, "0")}:00.000Z`,
    displayName: `Agent ${sessionId}`, state: "active", ...over,
  });

  test("a coordinator session joins one suggested group per task ID or pull request it shares with another session", () => {
    const rows = [
      ref("grok-bot", "bot-week", "task", TASK_ID, 1),
      ref("codex", "coder-1", "task", TASK_ID, 2),
      ref("grok-bot", "bot-week", "pr", "example-org/widget#42", 3),
      ref("grok-bot", "bot-week", "pr", "example-org/widget#42", 9),
      ref("claude", "coder-2", "pr", "example-org/widget#42", 4),
      ref("claude", "coder-2", "pr", "example-org/widget#43", 5),
    ];
    const groups = suggestedRefGroups(rows);
    expect(groups.map((group) => group.id)).toEqual(groups.map((group) => group.id).sort());
    expect(groups.every((group) => group.kind === "suggested" && group.memberCount === 2)).toBe(true);
    const pr = groups.find((group) => group.summary === "Pull request example-org/widget#42")!;
    const task = groups.find((group) => group.summary === `Task ${TASK_ID}`)!;
    expect(groups).toHaveLength(2);
    expect(pr.id).toMatch(/^wg_suggested_pr_[0-9a-f]{32}$/u);
    expect(task.id).toMatch(/^wg_suggested_task_[0-9a-f]{32}$/u);
    expect(pr.members.map((member) => [member.session.source, member.session.sessionId, member.membershipEvidence[0]!.eventId]))
      .toEqual([["claude", "coder-2", "ref-event-coder-2-4"], ["grok-bot", "bot-week", "ref-event-bot-week-3"]]);
    expect(pr.members.every((member) => member.role === "unknown" && member.membershipEvidence[0]!.kind === "mention")).toBe(true);
    expect(pr.ownerSessions).toEqual([]);
    expect(pr.pullRequests).toEqual([{
      repository: "example-org/widget",
      number: 42,
      relations: pr.members.map((member) => ({ session: member.session, relation: "mention", evidence: member.membershipEvidence })),
    }]);
    expect(task.pullRequests).toEqual([]);
    // Members are ordered by source, then session: codex before grok-bot.
    expect(task.members.map((member) => member.session.sessionId)).toEqual(["coder-1", "bot-week"]);
    // Stable identity: the same references in another order give the same groups.
    expect(suggestedRefGroups([...rows].reverse())).toEqual(groups);
    const page = workGroupsSnapshot("ws-a", [], [], new Date(at), "snapshot-refs", rows);
    expect(page.groups).toEqual(groups);
    expect(page.sourceCoverage.map((coverage) => coverage.source)).toEqual(["claude", "codex", "grok-bot"]);
  });

  test("the store reads references only when the tier flag is on, and refuses malformed or cross-tenant rows", async () => {
    const queries: string[] = [];
    const db = (rows: Record<string, unknown>[]) => ({
      query: async <R>(sql: string) => { queries.push(sql); return { rows: rows as R[] }; },
    });
    const good = {
      org_id: "org-a", workspace_id: "ws-a", source: "grok-bot", session_id: "bot", ref_kind: "pr",
      ref_value: "example-org/widget#42", evidence_event_id: "e1", evidence_observed_at: at, display_name: null, state: null,
    };
    expect(sqlWorkGroupsProducerStore(db([good])).refRows).toBeUndefined();
    const on = sqlWorkGroupsProducerStore(db([good]), { refTiers: true });
    expect(await on.refRows!("org-a", "ws-a", 5)).toEqual([{
      orgId: "org-a", workspaceId: "ws-a", source: "grok-bot", sessionId: "bot", refKind: "pr",
      refValue: "example-org/widget#42", eventId: "e1", observedAt: at, displayName: null, state: null,
    }]);
    expect(queries).toEqual([REF_ROWS_SQL]);
    for (const bad of [
      { ...good, ref_kind: "issue" },
      { ...good, ref_value: "Example-Org/widget#42" },
      { ...good, ref_kind: "task", ref_value: "not-a-uuid" },
    ])
      await expect(sqlWorkGroupsProducerStore(db([bad]), { refTiers: true }).refRows!("org-a", "ws-a", 5))
        .rejects.toThrow("work_groups_candidate_invalid");
    await expect(sqlWorkGroupsProducerStore(db([{ ...good, workspace_id: "ws-b" }]), { refTiers: true })
      .refRows!("org-a", "ws-a", 5)).rejects.toThrow("work_groups_cross_tenant_candidate");
  });

  test("a truncated reference input publishes nothing for that workspace", async () => {
    const published: string[] = [];
    const limits: number[] = [];
    const store: WorkGroupsProducerStore = {
      controls: { read: async () => new Map([["work_groups", true]]) },
      workspaces: async () => [{ orgId: "org-a", workspaceId: "ws-a" }],
      spawnRows: async () => [],
      taskRows: async () => [],
      refRows: async (_org, _ws, limit) => {
        limits.push(limit);
        return Array.from({ length: limit }, (_, i) => ref("codex", `s${i}`, "pr", "o/r#1", 1));
      },
      publish: async (_org, ws) => { published.push(ws); },
    };
    expect(await produceWorkGroupsOnce(store, "*", new Date(at))).toMatchObject({ published: 0, truncated: 1, failed: 0 });
    expect(limits).toEqual([WORK_GROUPS_MAX_REF_ROWS + 1]);
    expect(published).toEqual([]);
  });

  test("the flag is exact true and absent by default", () => {
    expect(workGroupsProducerConfig({}).refTiers).toBeUndefined();
    for (const value of ["1", "TRUE", " true", "false"])
      expect(workGroupsProducerConfig({ WORK_GROUPS_REF_TIERS_ENABLED: value }).refTiers).toBeUndefined();
    expect(workGroupsProducerConfig({ WORK_GROUPS_REF_TIERS_ENABLED: "true" }).refTiers).toBe(true);
  });
});

describe("relay tier (approach A)", () => {
  const row = (source: string, sessionId: string, refKind: RefRow["refKind"], refValue: string, observedAt: string,
    eventId = `e-${sessionId}-${refValue}`): RefRow => ({
    orgId: "org-a", workspaceId: "ws-a", source, sessionId, refKind, refValue, eventId, observedAt,
    displayName: sessionId, state: "active",
  });
  const M1 = "260772778702946304";
  const M2 = "260789092528046080";
  const M3 = "260789092528046099";

  test("isoWeek matches ISO 8601 across year ends", () => {
    expect(isoWeek("2026-12-31T10:00:00.000Z")).toBe("2026-W53");
    expect(isoWeek("2027-01-04T10:00:00.000Z")).toBe("2027-W01");
    expect(isoWeek("2024-12-30T00:00:00.000Z")).toBe("2025-W01");
    expect(isoWeek("2023-11-14T22:13:20.000Z")).toBe("2023-W46");
    expect(isoWeek("2021-01-03T12:00:00.000Z")).toBe("2020-W53");
  });

  test("sessions joined by shared message ids form one thread anchored on the smallest id", () => {
    const rows = [
      row("claude", "a", "relay_msg", M2, "2026-12-21T10:00:00.000Z"),
      row("codex", "b", "relay_msg", M2, "2026-12-21T10:01:00.000Z"),
      row("codex", "b", "relay_msg", M3, "2026-12-21T10:02:00.000Z"),
      row("claude", "c", "relay_msg", M3, "2026-12-21T10:03:00.000Z"),
      row("claude", "x", "relay_msg", M1, "2026-12-21T09:00:00.000Z"),
      row("codex", "y", "relay_msg", M1, "2026-12-21T09:01:00.000Z"),
      row("codex", "lonely", "relay_msg", "260000000000000001", "2026-12-21T09:01:00.000Z"),
    ];
    const groups = relayThreadGroups(rows);
    expect(groups.map((group) => group.members.map((member) => member.session.sessionId).sort())).toEqual(
      expect.arrayContaining([["a", "b", "c"], ["x", "y"]]));
    expect(groups).toHaveLength(2);
    const abc = groups.find((group) => group.memberCount === 3)!;
    expect(abc.kind).toBe("suggested");
    expect(abc.id).toBe(relayThreadGroups([...rows].reverse()).find((group) => group.memberCount === 3)!.id);
    expect(abc.edges.map((edge) => [edge.kind, edge.from.sessionId, edge.to?.sessionId])).toEqual([
      ["peer", "a", "b"], ["peer", "c", "b"],
    ].map(([k, f, t]) => [k, f, t]).sort());
    expect(abc.edges.every((edge) => edge.evidence.length === 2)).toBe(true);
  });

  test("a sender's Grok Bot week session joins every group its receivers are in, by the week of the message", () => {
    const rows = [
      // Two coding sessions mention the same PR; one also received a message from the bot in 2026-W52.
      row("claude", "coder-1", "pr", "o/r#7", "2026-12-21T10:00:00.000Z"),
      row("codex", "coder-2", "pr", "o/r#7", "2026-12-21T11:00:00.000Z"),
      row("claude", "coder-1", "relay_from", "lead-bot", "2026-12-21T09:30:00.000Z", "hdr-1"),
      // The bot's sessions: the per-bot session from before weekly mode and two week sessions.
      row("grok-bot", "bot-7", "relay_from", "lead-bot", "2026-11-01T00:00:00.000Z", "open-legacy"),
      row("grok-bot", "bot-7@2026-W51", "relay_from", "lead-bot", "2026-12-14T00:00:00.000Z", "open-51"),
      row("grok-bot", "bot-7@2026-W52", "relay_from", "lead-bot", "2026-12-21T00:00:00.000Z", "open-52"),
    ];
    const page = workGroupsSnapshot("ws-a", [], [], new Date(at), "snapshot-relay", rows);
    const pr = page.groups.find((group) => group.summary === "Pull request o/r#7")!;
    expect(pr.members.map((member) => member.session.sessionId)).toEqual(["coder-1", "coder-2", "bot-7@2026-W52"]);
    const bot = pr.members.find((member) => member.session.source === "grok-bot")!;
    expect(bot.membershipEvidence).toEqual([{ session: { source: "claude", sessionId: "coder-1" }, eventId: "hdr-1",
      observedAt: "2026-12-21T09:30:00.000Z", kind: "delegation" }]);
    expect(pr.edges).toEqual([{ kind: "delegation", from: { source: "grok-bot", sessionId: "bot-7@2026-W52" },
      to: { source: "claude", sessionId: "coder-1" }, evidence: bot.membershipEvidence }]);
    expect(pr.memberCount).toBe(3);
    // Without a week session for that week, the per-bot session is used; with neither, nothing is added.
    const legacyOnly = workGroupsSnapshot("ws-a", [], [], new Date(at), "s2",
      rows.filter((r) => !r.sessionId.startsWith("bot-7@")));
    expect(legacyOnly.groups[0]!.members.map((member) => member.session.sessionId)).toContain("bot-7");
    const none = workGroupsSnapshot("ws-a", [], [], new Date(at), "s3", rows.filter((r) => r.source !== "grok-bot"));
    expect(none.groups[0]!.members.map((member) => member.session.sessionId)).toEqual(["coder-1", "coder-2"]);
  });

  test("groups the relay tier does not touch keep their exact shape", () => {
    const groups = explicitTaskTitleGroups([task("a", "T", 1), task("b", "T", 2)]);
    const before = structuredClone(groups);
    expect(attachRelaySenders(groups, [row("grok-bot", "bot", "relay_from", "lead", at)])).toEqual(before);
  });
});
