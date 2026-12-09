/**
 * Work-group labels and the v2 publish/read boundary (slot 20261208013000, after the H3a pair 20261208011000/012000).
 * Labeller readers/writers and publish_v2 run as service_role; page_v2 is the read API's only new reader; the erase
 * function and its trigger function have no grants.
 */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261208013000_work_group_labels_v2.sql";

export const workGroupLabelsV2: LaneManifest = {
  lane: "work-group-labels-v2",
  owner: "pipeline-3 work-group labels; publish_v2 owned by HoopDb/migration owners (slot 20261208013000)",
  migration: MIGRATION,
  prefixes: [
    "sessions.work_group_label_inputs_v1(",
    "sessions.work_group_label_fence_v1(",
    "sessions.work_group_label_reserve_v1(",
    "sessions.work_group_label_settle_v1(",
    "sessions.work_group_label_reconcile_v1(",
    "sessions.work_group_label_unknowns_v1(",
    "sessions.work_group_label_control_generation_v1(",
    "sessions.work_group_labels_write_v1(",
    "sessions.work_group_labels_erase_session_v1(",
    "sessions.work_group_labels_erase_directory_v1(",
    "sessions.work_groups_publish_v2(",
    "sessions.work_groups_publish_semantic_v1(",
    "sessions.work_groups_page_v2(",
  ],
  grantSources: [{ path: MIGRATION, roles: ["service_role", "bulls96_read_api"] }],
  functions: {
    "sessions.work_group_label_inputs_v1(text,text,integer)": { secdef: true, grants: ["service_role"] },
    "sessions.work_group_label_fence_v1(text,text,text,jsonb)": { secdef: true, grants: ["service_role"] },
    "sessions.work_group_label_reserve_v1(text,text,jsonb)": { secdef: true, grants: ["service_role"] },
    "sessions.work_group_label_settle_v1(text,text,text,text,jsonb,text)": { secdef: true, grants: ["service_role"] },
    "sessions.work_group_label_reconcile_v1(text,text,integer)": { secdef: true, grants: ["service_role"] },
    "sessions.work_group_label_unknowns_v1(text,text,integer)": { secdef: true, grants: ["service_role"] },
    "sessions.work_group_label_control_generation_v1(text,text)": { secdef: true, grants: [] },
    "sessions.work_group_labels_write_v1(text,text,jsonb)": { secdef: true, grants: ["service_role"] },
    "sessions.work_groups_publish_v2(text,text,jsonb,jsonb)": { secdef: true, grants: ["service_role"] },
    "sessions.work_groups_publish_semantic_v1(text,text,jsonb,jsonb)": { secdef: true, grants: [] },
    "sessions.work_groups_page_v2(text,text,text,text,text,integer)": { secdef: true, grants: ["bulls96_read_api"] },
    "sessions.work_group_labels_erase_session_v1(text,text,text,text)": { secdef: true, grants: [] },
    "sessions.work_group_labels_erase_directory_v1()": { secdef: true, grants: [] },
  },
  replaces: {
    "sessions.session_intel_controls_v1(text,text)": {
      secdef: true,
      original: "supabase/migrations/20261206210000_work_groups.sql",
    },
  },
};
