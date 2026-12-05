import { describe, expect, test } from "bun:test";
import { createWorkGroupAuthority, WorkGroupInventoryUnavailable, type WorkGroupEvidenceInventory,
  type WorkGroupInventoryRow, type WorkGroupInventorySnapshot } from "../work-group-authority.ts";
import type { VerifiedIdentity } from "../app.ts";

const memberA: VerifiedIdentity = { orgId: "org-example", workspaceId: "workspace-one", userId: "user-a", scopes: ["rth:read"] };
const memberB: VerifiedIdentity = { ...memberA, userId: "user-b" };
const otherWorkspace: VerifiedIdentity = { ...memberA, workspaceId: "workspace-two" };
const row = (eventId: string, fingerprint = "a".repeat(64)): WorkGroupInventoryRow =>
  ({ source: "codex", sessionId: `session-${eventId}`, eventId, fingerprint });
const snapshot = (identity: VerifiedIdentity, rows: WorkGroupInventoryRow[]): WorkGroupInventorySnapshot =>
  ({ orgId: identity.orgId, workspaceId: identity.workspaceId, userId: identity.userId,
    scope: "workspace-uploaded-events/1", stateRevision: "source-generation-1", complete: true, rows });

describe("work-group grant adapter", () => {
  test("two live members receive the same workspace-uploaded keys; another workspace is refused", async () => {
    const rows = [row("one"), row("two")];
    const inventory: WorkGroupEvidenceInventory = {
      snapshot: async identity => identity.workspaceId === memberA.workspaceId ? snapshot(identity, rows) : null,
      events: async () => [],
    };
    const authority = createWorkGroupAuthority(inventory);
    const a = await authority.grants(memberA, 1000);
    const b = await authority.grants(memberB, 1000);
    expect(a?.eventKeys).toEqual(b?.eventKeys);
    expect(a?.revision).toBe(b?.revision);
    expect(a?.userId).toBe("user-a");
    expect(b?.userId).toBe("user-b");
    expect(await authority.grants(otherWorkspace, 1000)).toBeNull();
  });

  test("valid zero-key grant is nonempty and stable", async () => {
    const authority = createWorkGroupAuthority({ snapshot: async identity => snapshot(identity, []), events: async () => [] });
    const grant = await authority.grants(memberA, 1000);
    expect(grant?.eventKeys).toEqual([]);
    expect(grant?.scope).toBe("workspace-uploaded-events/1");
    expect(grant?.revision).toMatch(/^[0-9a-f]{64}$/);
    expect(grant?.revision).toBe((await authority.grants(memberA, 1000))?.revision);
  });

  test("changed key, readable version, scope or source generation changes revision", async () => {
    let rows = [row("one")];
    let scope = "workspace-uploaded-events/1";
    let stateRevision = "source-generation-1";
    const authority = createWorkGroupAuthority({
      snapshot: async identity => ({ ...snapshot(identity, rows), scope, stateRevision }), events: async () => [],
    });
    const first = await authority.grants(memberA, 1000);
    rows = [row("one", "b".repeat(64))];
    expect((await authority.grants(memberA, 1000))?.revision).not.toBe(first?.revision);
    rows = [row("one", "b".repeat(64)), row("two")];
    const added = await authority.grants(memberA, 1000);
    expect(added?.revision).not.toBe(first?.revision);
    rows = [row("one", "b".repeat(64))];
    expect((await authority.grants(memberA, 1000))?.revision).not.toBe(added?.revision);
    scope = "workspace-uploaded-events/2";
    expect((await authority.grants(memberA, 1000))?.revision).not.toBe(added?.revision);
    const beforeGeneration = await authority.grants(memberA, 1000);
    stateRevision = "source-generation-2";
    expect((await authority.grants(memberA, 1000))?.revision).not.toBe(beforeGeneration?.revision);
  });

  test("missing, incomplete, foreign or malformed inventory is unavailable", async () => {
    for (const value of [
      null,
      { ...snapshot(memberA, [row("one")]), complete: false },
      snapshot(otherWorkspace, [row("one")]),
      snapshot(memberB, [row("one")]),
      { ...snapshot(memberA, [row("one")]), orgId: "org-other" },
      snapshot(memberA, [row("one"), row("one")]),
      snapshot(memberA, [row("one", "wrong")]),
      snapshot(memberA, [null as unknown as WorkGroupInventoryRow]),
      { ...snapshot(memberA, []), scope: "" },
      { ...snapshot(memberA, []), stateRevision: "" },
    ]) {
      const authority = createWorkGroupAuthority({ snapshot: async () => value as WorkGroupInventorySnapshot | null, events: async () => [] });
      expect(await authority.grants(memberA, 1000)).toBeNull();
    }
    const authority = createWorkGroupAuthority({ snapshot: async () => { throw Error("down"); }, events: async () => [] });
    expect(await authority.grants(memberA, 1000)).toBeNull();
  });

  test("event read accepts only requested tenant-bound keys", async () => {
    const granted = row("one");
    const asOf = Date.parse("2026-12-05T00:00:00Z");
    let answer = [{ orgId: memberA.orgId, workspaceId: memberA.workspaceId, source: granted.source,
      sessionId: granted.sessionId, eventId: granted.eventId, ts: "2026-01-01T00:00:00Z", taskRef: { id: "item-a" } }];
    const authority = createWorkGroupAuthority({ snapshot: async identity => snapshot(identity, [granted]), events: async () => answer });
    const keys = [{ source: granted.source, sessionId: granted.sessionId, eventId: granted.eventId }];
    expect(await authority.events(memberA, keys, asOf)).toEqual(answer);
    answer = [{ ...answer[0]!, workspaceId: "workspace-two" }];
    await expect(authority.events(memberA, keys, asOf)).rejects.toBeInstanceOf(WorkGroupInventoryUnavailable);
    answer = [{ ...answer[0]!, workspaceId: memberA.workspaceId, eventId: "not-granted" }];
    await expect(authority.events(memberA, keys, asOf)).rejects.toBeInstanceOf(WorkGroupInventoryUnavailable);
    answer = [];
    await expect(authority.events(memberA, keys, asOf)).rejects.toBeInstanceOf(WorkGroupInventoryUnavailable);
    answer = [null as unknown as typeof answer[number]];
    await expect(authority.events(memberA, keys, asOf)).rejects.toBeInstanceOf(WorkGroupInventoryUnavailable);
  });
});
