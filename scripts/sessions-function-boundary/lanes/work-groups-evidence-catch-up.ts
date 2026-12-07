/** Runtime-only bounded search-job enqueue for hosted work-group evidence (slot 20261208011000). */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261208011000_work_group_evidence_catch_up.sql";

export const workGroupsEvidenceCatchUp: LaneManifest = {
  lane: "work-groups-evidence-catch-up",
  owner: "hosted work-group evidence runtime catch-up (slot 20261208011000)",
  migration: MIGRATION,
  prefixes: ["sessions.work_group_evidence_catch_up_v1("],
  grantSources: [],
  functions: {
    "sessions.work_group_evidence_catch_up_v1(integer)": {
      secdef: true,
      grants: [],
      runtimeOnly: true,
    },
  },
  replaces: {},
};
