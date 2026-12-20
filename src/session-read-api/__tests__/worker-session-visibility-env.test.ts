import { describe, expect, test } from "bun:test";
import { workerSessionVisibilityDeps } from "../../../packages/session-read-worker/src/index.ts";
import type { TenantRunner } from "../liveness.ts";

const run: TenantRunner = async () => { throw new Error("not called while wiring"); };

describe("read Worker session visibility env", () => {
  test("only exact true wires the SQL source and reuses the work-groups allowlist", () => {
    for (const value of [undefined, "", "1", "TRUE", "yes", " true", "true "])
      expect(workerSessionVisibilityDeps({ READ_API_SESSION_VISIBILITY_ENABLED: value }, run)).toEqual({});
    const deps = workerSessionVisibilityDeps({
      READ_API_SESSION_VISIBILITY_ENABLED: "true",
      READ_API_WORK_GROUPS_WORKSPACES: "workspace-a, workspace-b",
    }, run);
    expect(deps.sessionVisibility?.enabled).toBe(true);
    expect(deps.sessionVisibility?.workspaces).toEqual(new Set(["workspace-a", "workspace-b"]));
    expect(typeof deps.sessionVisibility?.source.visible).toBe("function");
    expect(workerSessionVisibilityDeps({ READ_API_SESSION_VISIBILITY_ENABLED: "true" }, run).sessionVisibility?.workspaces).toEqual(new Set());
  });
});
