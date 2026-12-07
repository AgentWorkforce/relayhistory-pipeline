import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261207050751_hosted_turns_neon_free.sql";

export const hostedTurnsNeonFree: LaneManifest = {
  lane: "hosted-turns-neon-free",
  owner: "hosted turns frozen-source proof",
  migration: MIGRATION,
  prefixes: ["sessions.session_neon_free_for("],
  grantSources: [{ path: MIGRATION, roles: ["bulls96_read_api"] }],
  functions: {
    "sessions.session_neon_free_for(text,text)": { secdef: true, grants: ["bulls96_read_api"] },
  },
  replaces: {},
};
