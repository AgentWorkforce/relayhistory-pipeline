import type { LaneManifest } from "../types.ts";

const migration = "supabase/migrations/20261206194818_coordination_advisor_dirty_workspaces.sql";
export const coordinationAdvisorDirtyWorkspaces: LaneManifest = {
  lane: "coordination-advisor-dirty-workspaces",
  owner: "coordination advisor workspace wakes",
  migration,
  prefixes: ["sessions.coordination_advisor_dirty_"],
  grantSources: [{ path: migration, roles: ["service_role", "search_consumer_runtime"] }],
  functions: {
    "sessions.coordination_advisor_dirty_backstop_v1(text[],text,text,integer)": { secdef: true, grants: ["service_role"] },
    "sessions.coordination_advisor_dirty_claim_v1(text[],integer)": { secdef: true, grants: ["service_role"] },
    "sessions.coordination_advisor_dirty_finish_v1(text,text,uuid,uuid,boolean)": { secdef: true, grants: ["service_role"] },
    "sessions.coordination_advisor_dirty_mark_v1(text,text)": { secdef: true, grants: ["service_role", "search_consumer_runtime"] },
  },
  replaces: {},
};
