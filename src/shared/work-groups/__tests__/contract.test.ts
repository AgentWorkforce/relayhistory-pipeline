import { expect, test } from "bun:test";
import { z } from "zod";
import { workGroupsPageSchema } from "../index";
import first from "../fixtures/page-one.json";
import last from "../fixtures/page-two.json";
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
