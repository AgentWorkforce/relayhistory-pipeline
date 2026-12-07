import { expect, spyOn, test } from "bun:test";
import { advisorDirtyMarker, type AdvisorWorkspace } from "../advisor-dirty-marker.ts";
import { log } from "../log.ts";

test("marks are detached, coalesce while pending, and a rejected mark cannot block the next", async () => {
  const queued: AdvisorWorkspace[] = [];
  const blocked = Promise.withResolvers<void>();
  const drained = Promise.withResolvers<void>();
  const scope = { orgId: "org", workspaceId: "ws" };
  const other = { orgId: "other", workspaceId: "ws" };
  const warn = spyOn(log, "warn");
  try {
    const mark = advisorDirtyMarker(async (workspace) => {
      queued.push(workspace);
      if (queued.length === 1) await blocked.promise;
      if (queued.length === 3) drained.resolve();
    });
    expect(mark(scope)).toBeUndefined();
    mark(scope);
    mark(scope);
    mark(other);
    expect(queued).toEqual([scope]);
    blocked.reject(new Error("fixture connection failure"));
    await drained.promise;
    expect(warn).toHaveBeenCalledWith("coordination advisor dirty mark failed", { count: 1 });
    expect(queued).toEqual([scope, scope, other]);
  } finally {
    warn.mockRestore();
  }
});
