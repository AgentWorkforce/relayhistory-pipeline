import { expect, test } from "bun:test";
import { workGroupsPageSchema } from "../../shared/work-groups/index.ts";
import { randomBytes } from "node:crypto";
import { authenticatedWorkGroupCursors } from "../work-group-cursor.ts";
import { eventFacts, projectGroups, workGroupPager } from "../work-groups.ts";

const viewer = { orgId: "org", userId: "viewer", scopes: ["rth:read"], authorizationRevision: "v1" };
const dedicatedKey = randomBytes(32);
const pagerForTest = () => {
  const page = workGroupPager(authenticatedWorkGroupCursors(dedicatedKey));
  return (v: typeof viewer, ws: string, items: typeof groups, token?: string, now?: number) =>
    page(v, ws, items, token, now, { scope: "workspace", revision: v.authorizationRevision });
};
const events = Array.from({ length: 30 }, (_, n) => ({ source: "synthetic", sessionId: "session", eventId: String(n), ts: "1970-01-01T00:00:00Z", taskRef: { id: String(n) } }));
const groups = projectGroups(eventFacts(events));
test("replay order and duplicate evidence preserve groups, counts, and references", () => {
  expect(projectGroups(eventFacts([...events, ...events].reverse()))).toEqual(groups);
  expect(groups).toHaveLength(30);
  expect(groups.every(g => g.memberCount === 1 && g.evidence.length === 1)).toBe(true);
});
test("continuation binds viewer, workspace, visible snapshot and expiry", () => {
  const page = pagerForTest();
  const first = page(viewer, "ws", groups, undefined, 0);
  expect(workGroupsPageSchema.parse(first)).toEqual(first);
  const token = first.nextCursor!;
  const next = page(viewer, "ws", groups, token, 1);
  expect(next.groups).toEqual(groups.slice(first.groups.length));
  expect(next.asOf).toBe(first.asOf);
  expect(next.nextCursor).toBeNull();
  expect(() => page({ ...viewer, authorizationRevision: "v2" }, "ws", groups, token, 1)).toThrow();
  expect(() => workGroupPager()(viewer, "ws", groups)).toThrow();
  expect(() => page(viewer, "ws", groups, crypto.randomUUID(), 1)).toThrow();
  expect(() => page({ ...viewer, userId: "other" }, "ws", groups, token, 1)).toThrow();
  expect(() => page(viewer, "other", groups, token, 1)).toThrow();
  expect(() => page(viewer, "ws", groups.slice(1), token, 1)).toThrow();
  expect(() => page(viewer, "ws", groups, token, 300000)).toThrow();
});
test("revoking one participant rejects the saved cursor even when every item id survives", () => {
  const owner = { ...events[0]!, sessionId: "owner" };
  const peer = { ...owner, sessionId: "peer", eventId: "peer-declaration" };
  const visible = [...events.slice(1), owner];
  const before = projectGroups(eventFacts([...visible, peer]));
  const after = projectGroups(eventFacts(visible));
  expect(before.map(g => g.id)).toEqual(after.map(g => g.id));
  const pager = pagerForTest();
  const cursor = pager(viewer, "ws", before).nextCursor!;
  expect(() => pager(viewer, "ws", after, cursor)).toThrow();
  const ownerGroup = after.find(g => g.members.some(m => m.session.sessionId === "owner"))!;
  expect(ownerGroup.memberCount).toBe(1);
  expect(JSON.stringify(ownerGroup)).not.toContain("peer-declaration");
});

test("renaming summaries keeps group IDs on the same pages in a new traversal", () => {
  function traverse(items: typeof groups) {
    const pager = pagerForTest();
    const first = pager(viewer, "ws", items);
    const next = pager(viewer, "ws", items, first.nextCursor!);
    return [first, next].map(page => page.groups.map(g => g.id));
  }
  const renamed = groups.map((g, i) => ({ ...g, summary: String(groups.length - i) }));
  expect(traverse(renamed)).toEqual(traverse(groups));
});

test("M1 fixture membership, typed edges and all PR relations replay only for visible participants", async () => {
  const fixture = workGroupsPageSchema.parse((await import("../../shared/work-groups/fixtures/page-one.json")).default);
  const first = fixture.groups[0]!;
  const facts = first.members.flatMap(member => member.membershipEvidence.map(evidence => ({
    groupKind: first.kind, anchor: "item", summary: first.summary, evidence,
  })));
  const id = projectGroups(facts, Date.parse(fixture.asOf))[0]!.id;
  const links = new Map([[id, { edges: [...first.edges, ...first.edges], pullRequests: [...first.pullRequests, ...first.pullRequests] }]]);
  const [item] = projectGroups(facts, Date.parse(fixture.asOf), links);
  expect(item!.memberCount).toBe(3);
  expect(item!.summary).toBe(first.summary);
  expect(item!.edges).toHaveLength(first.edges.length);
  for (const edge of first.edges) expect(item!.edges).toContainEqual(edge);
  expect(item!.edges.some(e => e.kind === "reports_to")).toBe(false);
  expect(item!.pullRequests).toHaveLength(2);
  for (const pr of first.pullRequests) {
    const found = item!.pullRequests.find(p => p.repository === pr.repository && p.number === pr.number)!;
    expect(found.relations).toHaveLength(pr.relations.length);
    for (const relation of pr.relations) expect(found.relations).toContainEqual(relation);
  }
  const [owner, peer, child] = first.members;
  const [reduced] = projectGroups(facts.filter(f => f.evidence.session.sessionId === owner!.session.sessionId), Date.parse(fixture.asOf), links);
  expect(reduced!.memberCount).toBe(1);
  expect(JSON.stringify(reduced)).not.toContain(peer!.session.sessionId);
  expect(JSON.stringify(reduced)).not.toContain(child!.session.sessionId);
  const pager = pagerForTest();
  const view = () => pager(viewer, fixture.workspace, [item!], undefined, Date.parse(fixture.asOf));
  expect(workGroupsPageSchema.parse(view())).toEqual(view());
});

test("a corrected task title labels the same explicit item deterministically", () => {
  const older = { ...events[0]!, taskTitle: "First title" };
  const newer = { ...older, ts: "2000-01-01T00:00:00Z", eventId: "new", taskTitle: "Current title" };
  const original = projectGroups(eventFacts([older]))[0]!;
  const corrected = projectGroups(eventFacts([newer, older, newer]))[0]!;
  expect(corrected.id).toBe(original.id);
  expect(corrected.summary).toBe("Current title");
});

test("cursor authentication rejects a modified ciphertext and a different replica key", () => {
  const page = pagerForTest();
  const token = page(viewer, "ws", groups).nextCursor!;
  const bytes = Buffer.from(token, "base64url");
  bytes[bytes.length - 1] = bytes[bytes.length - 1]! ^ 1;
  expect(() => page(viewer, "ws", groups, bytes.toString("base64url"))).toThrow();
  expect(() => authenticatedWorkGroupCursors(randomBytes(32)).open(token)).toThrow();
});

test("the same participant retains independent declaration and inference evidence", async () => {
  const first = workGroupsPageSchema.parse((await import("../../shared/work-groups/fixtures/page-one.json")).default);
  const second = workGroupsPageSchema.parse((await import("../../shared/work-groups/fixtures/page-two.json")).default);
  const associations = [first, second].flatMap(page => {
    const group = page.groups[0]!;
    const participant = group.members.find(m => m.session.source === "synthetic" && m.session.sessionId === "example-a")!;
    return participant.membershipEvidence.map(evidence => ({ groupKind: group.kind, anchor: "same-anchor", summary: null, evidence }));
  });
  const projected = projectGroups([...associations, ...associations], Date.parse(first.asOf));
  expect(projected.map(g => g.kind)).toEqual(["explicit", "suggested"]);
  for (const group of projected) {
    const expected = associations.filter(a => a.groupKind === group.kind).map(a => a.evidence);
    expect(group.memberCount).toBe(1);
    expect(group.members[0]!.membershipEvidence).toEqual(expected);
    expect(group.summary).toBeNull();
  }
  const page = workGroupsPageSchema.parse(workGroupPager()(viewer, first.workspace, projected));
  expect(page.sourceCoverage.every(c => c.through === null)).toBe(true);
});
