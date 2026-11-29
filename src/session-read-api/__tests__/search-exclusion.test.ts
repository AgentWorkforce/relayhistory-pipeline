import { expect, test } from "bun:test";
import { assertOrgSearchServable, OrgSearchRefusal } from "../search-exclusion.ts";
import { enrolledOrgLookup } from "../../session-ingest/org-bridge-gate.ts";
import { orgEnrollmentKey } from "../../session-ingest/ledger-s3.ts";
import { objectKey } from "../../shared/vendor.ts";
import { scratchStore } from "../../session-ingest/__tests__/support.ts";

test("assertOrgSearchServable: enrolled is a terminal 409, an unreadable lookup a 503, unenrolled serves", async () => {
  await expect(assertOrgSearchServable(async () => false, "org-a")).resolves.toBeUndefined();
  const enrolled = await assertOrgSearchServable(async () => true, "org-a").then(() => null, (e) => e);
  expect(enrolled).toBeInstanceOf(OrgSearchRefusal);
  expect(enrolled).toMatchObject({ status: 409, code: "search_excluded", reason: "org_enrolled" });
  const down = await assertOrgSearchServable(async () => { throw new Error("down"); }, "org-a").then(() => null, (e) => e);
  expect(down).toMatchObject({ status: 503, code: "backend_unavailable", reason: "enrollment_unavailable" });
});

test("enrolledOrgLookup: a fresh read every call; absent and withdrawn are not enrolled; an invalid object throws (fail closed)", async () => {
  const s = scratchStore();
  try {
    const lookup = enrolledOrgLookup(s.store, "96bulls");
    const put = (doc: unknown) => s.store.put(objectKey(orgEnrollmentKey("96bulls", "org-a")), new TextEncoder().encode(typeof doc === "string" ? doc : JSON.stringify(doc)));
    const doc = { v: 1, kind: "org-cutover-enrollment", orgId: "org-a", generation: 1, requestSha256: "d".repeat(64), state: "enrolled", withdrawn: null, writtenAtMs: 1 };
    expect(await lookup("org-a")).toBe(false); // absent
    await put(doc);
    expect(await lookup("org-a")).toBe(true); // enrolled, read fresh (no cache)
    await put({ ...doc, state: "withdrawn", withdrawn: "install_failed", writtenAtMs: 2 });
    expect(await lookup("org-a")).toBe(false); // withdrawn
    await put("{not json");
    await expect(lookup("org-a")).rejects.toMatchObject({ code: "enrollment_invalid" });
    await put({ ...doc, orgId: "org-b" });
    await expect(lookup("org-a")).rejects.toMatchObject({ code: "enrollment_invalid" }); // another org's object
    // And the route helper over the real lookup: enrolled -> 409, invalid -> 503.
    await put(doc);
    await expect(assertOrgSearchServable(lookup, "org-a")).rejects.toMatchObject({ status: 409, reason: "org_enrolled" });
    await put("{not json");
    await expect(assertOrgSearchServable(lookup, "org-a")).rejects.toMatchObject({ status: 503, reason: "enrollment_unavailable" });
  } finally {
    s.done();
  }
});
