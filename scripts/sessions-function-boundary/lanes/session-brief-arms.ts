/**
 * Lane: session-brief-arms (T144 under T130, registry slot 062520).
 * supabase/migrations/20261105062520_session_brief_trailing.sql owns four SECURITY DEFINER functions:
 *   session_brief_arm_v1       record a committed object on sessions.session_brief_arms (revalidated against the
 *                              live session_index row); no runtime grant
 *   session_brief_arm_enabled  the 'brief' control (global AND workspace rows); no runtime grant
 *   session_brief_armed_v1     did the SQL producer record this commit? EXECUTE to service_role (the legacy
 *                              indexer's exclusive producer check)
 *   session_brief_arm_on_index the AFTER INSERT OR UPDATE OF revision trigger on session_index (both hook paths);
 *                              no runtime grant
 * It also replaces sessions.session_briefs_forget (20261102000000's body plus the arm record); the ACL is kept. The prefixes are the exact names plus "(", so they claim nothing else under sessions.session_brief*.
 */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261105062520_session_brief_trailing.sql";

export const sessionBriefArms: LaneManifest = {
  lane: "session-brief-arms",
  owner: "T144 session-brief trigger (review/t144-session-brief-trigger, slot 062520)",
  migration: MIGRATION,
  prefixes: ["sessions.session_brief_arm_v1(", "sessions.session_brief_arm_enabled(", "sessions.session_brief_arm_on_index(",
    "sessions.session_brief_armed_v1("],
  grantSources: [{ path: MIGRATION, roles: ["service_role"] }],
  functions: {
    "sessions.session_brief_arm_v1(text,text,text,text,text,bigint,text,bytea,text,boolean)": { secdef: true, grants: [] },
    "sessions.session_brief_arm_enabled(text,text)": { secdef: true, grants: [] },
    "sessions.session_brief_armed_v1(text,text,text,text,text,bigint)": { secdef: true, grants: ["service_role"] },
    "sessions.session_brief_arm_on_index()": { secdef: true, grants: [] },
  },
  replaces: {
    // The erase trigger function: its body plus the arm record; ACL kept (owner-only).
    "sessions.session_briefs_forget()": { secdef: true, original: "supabase/migrations/20261102000000_session_briefs.sql" },
  },
};
