import { expect, test } from "bun:test";
import { serviceSummaryFallback } from "../service-summary.ts";
import type { TenantRunner } from "../liveness.ts";

const neverRun: TenantRunner = async () => { throw new Error("unexpected SQL"); };

test("summary fallback default/nonexact flags do not read broken key custody or construct storage", async () => {
  for (const value of [undefined, "", "false", "1", "TRUE", " true", "true "])
    expect(await serviceSummaryFallback({ READ_API_SUMMARY_FALLBACK_ENABLED: value,
      LOCKER_PROVIDER: "unknown", SUMMARY_MASTER_KEYS_FILE: "/nonexistent/synthetic-file" }, neverRun)).toBeUndefined();
});

test("enabled fallback requires the same org-derived Locker layout as canonical reads", async () => {
  await expect(serviceSummaryFallback({ READ_API_SUMMARY_FALLBACK_ENABLED: "true" }, neverRun)).rejects.toThrow("LOCKER_BUCKET");
  for (const value of [undefined, "false", "TRUE", " true"])
    await expect(serviceSummaryFallback({ READ_API_SUMMARY_FALLBACK_ENABLED: "true", LOCKER_BUCKET: "fixture",
      PIPELINE_ORG_FROM_PREFIX: value }, neverRun)).rejects.toThrow("PIPELINE_ORG_FROM_PREFIX=true");
});
