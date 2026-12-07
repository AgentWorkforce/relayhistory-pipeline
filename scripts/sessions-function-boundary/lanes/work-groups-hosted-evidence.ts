/** Hosted declaration/spawn evidence for work-group readers (slot 20261207055000). */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261207055000_work_group_hosted_evidence.sql";

export const workGroupsHostedEvidence: LaneManifest = {
  lane: "work-groups-hosted-evidence",
  owner: "hosted work-group evidence and reprojection bootstrap (slot 20261207055000)",
  migration: MIGRATION,
  prefixes: ["sessions.session_directory_work_group_evidence_guard("],
  // CREATE OR REPLACE keeps both reader ACLs. Their owning lanes retain the
  // grant contract, so this lane does not claim a new grant.
  grantSources: [],
  functions: {
    "sessions.session_directory_work_group_evidence_guard()": { secdef: false, grants: [] },
  },
  replaces: {
    "sessions.work_groups_task_rows_v1(text,text,integer)": {
      secdef: true,
      original: "supabase/migrations/20261206212000_work_group_task_titles.sql",
    },
    "sessions.work_groups_spawn_rows_v1(text,text,integer)": {
      secdef: true,
      original: "supabase/migrations/20261206211000_work_group_agent_identity.sql",
    },
  },
};
