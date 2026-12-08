/**
 * 96bulls 0007: operator erase with Bob Costas running (design rev 6, option A). The runtime role loses direct
 * privilege on sessions.session_summaries; current Bob writes through these SECURITY DEFINER functions (service_role
 * EXECUTE, mirrored onto the runtime role by the migrator) and reads sessions.session_summaries_runtime.
 */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "src/hoopdb/migrations/0007_summary_erase_cutover.sql";
const WORKER = { secdef: true, grants: ["service_role"] } as const;

export const summaryEraseCutover: LaneManifest = {
  lane: "summary-erase-cutover",
  owner: "sessions-erase-worker-fence (design rev 6 option A, 96bulls 0007)",
  migration: MIGRATION,
  prefixes: ["sessions.summary_erase_statement_gate(", "sessions.summary_write_fenced_v1(", "sessions.summary_publish_v1(", "sessions.summary_stamp_turns_v1("],
  grantSources: [{ path: MIGRATION, roles: ["service_role"] }],
  functions: {
    "sessions.summary_erase_statement_gate()": { secdef: true, grants: [] },
    "sessions.summary_write_fenced_v1(text,text,text,text[])": WORKER,
    "sessions.summary_publish_v1(jsonb)": WORKER,
    "sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)": WORKER,
  },
  replaces: {},
};
