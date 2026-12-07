/** Bounded current task-title declarations with convergence-event evidence (slot 20261206212000). */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261206212000_work_group_task_titles.sql";

export const workGroupsTaskTitles: LaneManifest = {
  lane: "work-groups-task-titles",
  owner: "work-groups producer task-title tier (slot 20261206212000)",
  migration: MIGRATION,
  prefixes: ["sessions.work_groups_task_rows_v1("],
  grantSources: [{ path: MIGRATION, roles: ["service_role"] }],
  functions: {
    "sessions.work_groups_task_rows_v1(text,text,integer)": { secdef: true, grants: ["service_role"] },
  },
  replaces: {},
};
