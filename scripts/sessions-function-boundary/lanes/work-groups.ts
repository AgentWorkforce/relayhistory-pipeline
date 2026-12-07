/**
 * Frozen work-group snapshot publisher, viewer-filtered read API page and
 * conservative directory/user erasure trigger (slot 20261206210000).
 */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261206210000_work_groups.sql";

export const workGroups: LaneManifest = {
  lane: "work-groups",
  owner: "work-groups producer and read API (slot 20261206210000)",
  migration: MIGRATION,
  prefixes: [
    "sessions.work_groups_publish_v1(",
    "sessions.work_groups_workspaces_v1(",
    "sessions.work_groups_spawn_rows_v1(",
    "sessions.work_groups_page_v1(",
    "sessions.work_groups_erase_directory_v1(",
  ],
  grantSources: [{ path: MIGRATION, roles: ["service_role", "bulls96_read_api"] }],
  functions: {
    "sessions.work_groups_publish_v1(text,text,jsonb)": { secdef: true, grants: ["service_role"] },
    "sessions.work_groups_workspaces_v1(text[],text,text,integer)": { secdef: true, grants: ["service_role"] },
    "sessions.work_groups_spawn_rows_v1(text,text,integer)": { secdef: true, grants: ["service_role"] },
    "sessions.work_groups_page_v1(text,text,text,text,text,integer)": { secdef: true, grants: ["bulls96_read_api"] },
    "sessions.work_groups_erase_directory_v1()": { secdef: true, grants: [] },
  },
  replaces: {
    "sessions.session_intel_controls_v1(text,text)": {
      secdef: true,
      original: "supabase/migrations/20261105062160_session_intel_controls.sql",
    },
  },
};
