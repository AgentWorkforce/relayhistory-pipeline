import { expect, test } from "bun:test";
import { z } from "zod";
import { compareWorkGroupIds, matchesWorkGroupCursorBinding, WORK_GROUPS_CONTRACT, workGroupsPageSchema } from "../index";
import first from "../fixtures/page-one.json";
import last from "../fixtures/page-two.json";
import reduced from "../fixtures/after-revocation.json";
import parityCases from "../fixtures/parity-cases.json";
import coverage from "../fixtures/coverage.json";
import schema from "../work-groups-v1.schema.json";

test("published JSON Schema matches the reusable response type", () => {
  expect(schema).toEqual(z.toJSONSchema(workGroupsPageSchema, { reused: "ref" }));
});

test("goldens continue one snapshot and count visible, distinct members", () => {
  for (const page of [first, last]) {
    const parsed = workGroupsPageSchema.parse(page);
    for (const group of parsed.groups) {
      expect(new Set(group.members.map(member => JSON.stringify(member.session))).size).toBe(group.memberCount);
      expect(group.members.length).toBe(group.memberCount);
    }
  }
  expect(last.snapshotId).toBe(first.snapshotId);
  expect(last.asOf).toBe(first.asOf);
  expect(first.nextCursor).toBeTruthy();
  expect(last.nextCursor).toBeNull();
});

test("rejects other contracts, unrecognized evidence, and empty continuation", () => {
  expect(workGroupsPageSchema.safeParse({ ...first, contract: "session-intel-workspace/1" }).success).toBe(false);
  expect(workGroupsPageSchema.safeParse({ ...first, nextCursor: "" }).success).toBe(false);
  const invalid = structuredClone(first);
  invalid.groups[0].edges[0].evidence[0].kind = "guessed";
  expect(workGroupsPageSchema.safeParse(invalid).success).toBe(false);
});

test("item and participant warnings use their own activity and the shared UTC threshold", () => {
  for (const golden of [first, last, reduced, coverage]) {
    const page = workGroupsPageSchema.parse(golden);
    for (const item of page.groups) {
      expect(item.ownerSessions).toEqual(item.members.filter(m => m.role === "owner").map(m => m.session));
      const newest = item.members.flatMap(m => m.latestActivity ? [m.latestActivity] : [])
        .sort((a, b) => Date.parse(b.at) - Date.parse(a.at))[0] ?? null;
      expect(item.latestActivity).toEqual(newest);

      for (const row of [
        { ...item, eligible: item.state === "open", exempt: item.state === "completed", flag: item.stalledOpen },
        ...item.members.map(m => {
          if (m.latestActivity) expect(m.latestActivity.session).toEqual(m.session);
          return { ...m, eligible: m.lifecycle === "running", exempt: m.lifecycle === "ended", flag: m.idle };
        }),
      ]) {
        let expected: boolean | null = null;
        if (row.exempt) expected = false;
        else if (row.eligible && row.activityCoverage === "complete" && row.latestActivity) {
          expected = Date.parse(page.asOf) - Date.parse(row.latestActivity.at) >= page.inactivityDays * 86_400_000;
        }
        expect(row.flag).toBe(expected);
      }
    }
  }
  expect(coverage.groups.map(g => g.stalledOpen)).toEqual([true, null, null, null]);
  expect(first.groups[0].members.map(m => m.idle)).toEqual([true, false, null]);
});

test("revoked contributor disappears from counts, ownership, evidence and item activity", () => {
  const full = first.groups[0];
  const visible = reduced.groups[0];
  expect(visible.id).toBe(full.id);
  expect(reduced.snapshotId).not.toBe(first.snapshotId);
  expect(visible.members).toEqual([full.members[0]]);
  expect(visible.memberCount).toBe(1);
  expect(JSON.stringify(reduced)).not.toContain(full.members[1].session.sessionId);
  expect(visible.latestActivity).toEqual(full.members[0].latestActivity);
  expect(visible.stalledOpen).toBe(true);
});

test("inactivity policy requires a positive whole day count", () => {
  for (const inactivityDays of [0, -1, 1.5]) {
    expect(workGroupsPageSchema.safeParse({ ...first, inactivityDays }).success).toBe(false);
  }
});

test("equally authorized Web and Desktop cases pin the same response golden", () => {
  const [web, desktop] = parityCases;
  expect(parityCases.map(c => c.client)).toEqual(["web", "desktop"]);
  expect({ ...desktop, client: "web" }).toEqual(web);
  expect(web.expectedPage).toBe("page-one.json");
  expect(first.workspace).toBe(web.workspace);
  expect(first.snapshotId).toBe(web.snapshotId);
});

test("continuation checks the current viewer and membership revision between pages", () => {
  const saved = {
    contract: WORK_GROUPS_CONTRACT,
    organization: "example-org",
    workspace: first.workspace,
    viewer: "viewer-a",
    scope: "personal",
    authorizationRevision: "before-revocation",
    query: "all",
    snapshotId: first.snapshotId,
    asOf: first.asOf,
    inactivityDays: first.inactivityDays,
  } as const;
  expect(matchesWorkGroupCursorBinding(saved, { ...saved })).toBe(true);
  expect(matchesWorkGroupCursorBinding(saved, { ...saved, viewer: "viewer-b" })).toBe(false);
  expect(matchesWorkGroupCursorBinding(saved, { ...saved, authorizationRevision: "after-revocation" })).toBe(false);
  expect(matchesWorkGroupCursorBinding(saved, { ...saved, snapshotId: reduced.snapshotId })).toBe(false);
});

test("changing summaries cannot reorder results or move an item over a page boundary", () => {
  const groups = [last.groups[0], first.groups[0]];
  const expected = [first.groups[0].id, last.groups[0].id];
  expect(groups.toSorted(compareWorkGroupIds).map(g => g.id)).toEqual(expected);
  const renamed = groups.map((g, i) => ({ ...g, summary: i === 0 ? "A" : "Z" }));
  expect(renamed.toSorted(compareWorkGroupIds).map(g => g.id)).toEqual(expected);
});

test("two peers and a spawned child retain distinct identities, fork and reopened request evidence", () => {
  const g = first.groups[0];
  const [owner, peer, child] = g.members;
  expect(owner.displayName).toBe(peer.displayName);
  expect(g.edges.find(e => e.kind === "peer")).toMatchObject({ from: owner.session, to: peer.session });
  expect(g.edges.find(e => e.kind === "spawn")).toMatchObject({ from: owner.session, to: child.session });
  expect(g.edges.find(e => e.kind === "fork")).toMatchObject({ from: peer.session, to: child.session });
  expect(g.edges.some(e => e.kind === "reports_to")).toBe(false);
  expect(g.decisions[0]).toMatchObject({ status: "reopened", resolution: null });
  expect(g.decisions[0].evidence.map(e => e.kind)).toEqual(["request", "resolved", "reopened"]);
  expect(g.pullRequests.map(pr => [pr.repository, pr.number])).toEqual([["example/demo", 7], ["example/demo", 11]]);
  expect(g.pullRequests[0].relations.map(r => [r.session, r.relation])).toEqual([
    [owner.session, "owner"], [peer.session, "mention"],
  ]);
  for (const pr of g.pullRequests) {
    const keys = pr.relations.map(r => JSON.stringify([r.session, r.relation]));
    expect(new Set(keys).size).toBe(keys.length);
    for (const r of pr.relations) expect(r.evidence.length).toBeGreaterThan(0);
  }
});
