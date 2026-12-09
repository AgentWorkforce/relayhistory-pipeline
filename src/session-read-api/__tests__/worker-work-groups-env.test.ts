import { describe, expect, test } from "bun:test";
import { workerWorkGroupsDeps } from "../../../packages/session-read-worker/src/index.ts";
import type { TenantRunner } from "../liveness.ts";

const run: TenantRunner = async () => { throw new Error("not called while wiring"); };

describe("read Worker work-groups env", () => {
  test("only exact true wires the SQL source and the independently supplied secret key", () => {
    for (const value of [undefined, "", "1", "TRUE", "yes", " true", "true "])
      expect(workerWorkGroupsDeps({ READ_API_WORK_GROUPS_ENABLED: value }, run)).toEqual({});
    const key = "worker-cursor-key-at-least-thirty-two-bytes";
    const deps = workerWorkGroupsDeps({ READ_API_WORK_GROUPS_ENABLED: "true", READ_API_WORK_GROUPS_CURSOR_KEY: key }, run);
    expect(deps.workGroups?.enabled).toBe(true);
    expect(deps.workGroups?.cursorKey).toBe(key);
    expect(typeof deps.workGroups?.source.page).toBe("function");
    expect(workerWorkGroupsDeps({ READ_API_WORK_GROUPS_ENABLED: "true" }, run).workGroups?.cursorKey).toBeUndefined();
  });

  test("contract 2 wires only with an exact true v2 flag on an enabled route", () => {
    expect(workerWorkGroupsDeps({ READ_API_WORK_GROUPS_ENABLED: "true" }, run).workGroups).not.toHaveProperty("v2");
    for (const value of [undefined, "", "1", "TRUE", " true"])
      expect(workerWorkGroupsDeps({ READ_API_WORK_GROUPS_ENABLED: "true", READ_API_WORK_GROUPS_V2_ENABLED: value }, run).workGroups)
        .not.toHaveProperty("v2");
    expect(workerWorkGroupsDeps({ READ_API_WORK_GROUPS_V2_ENABLED: "true" }, run)).toEqual({});
    const v2 = workerWorkGroupsDeps({ READ_API_WORK_GROUPS_ENABLED: "true", READ_API_WORK_GROUPS_V2_ENABLED: "true" }, run).workGroups?.v2;
    expect(v2?.enabled).toBe(true);
    expect(typeof v2?.source.page).toBe("function");
  });
});
