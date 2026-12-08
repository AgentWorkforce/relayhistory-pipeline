/** Runtime-only catch-up+heartbeat wrapper for hosted work-group evidence (slot 20261208012000). */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261208012000_work_group_evidence_bootstrap_activation.sql";

export const workGroupsEvidenceBootstrapActivation: LaneManifest = {
  lane: "work-groups-evidence-bootstrap-activation",
  owner: "hosted work-group evidence bootstrap runtime proof (slot 20261208012000)",
  migration: MIGRATION,
  prefixes: ["sessions.work_group_evidence_catch_up_run_v1("],
  grantSources: [],
  functions: {
    "sessions.work_group_evidence_catch_up_run_v1(integer)": {
      secdef: true,
      grants: [],
      runtimeOnly: true,
    },
  },
  replaces: {},
};
