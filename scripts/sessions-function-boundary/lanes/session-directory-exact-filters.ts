/** Additive read-only native exact list-filter RPC. */
import type { LaneManifest } from "../types.ts";

const T = "timestamp with time zone";
const A12 = Array(12).fill("text[]").join(",");

export const sessionDirectoryExactFilters: LaneManifest = {
  lane: "session-directory-exact-filters", owner: "native exact list filters (slot 062400)",
  migration: "supabase/migrations/20261105062400_session_directory_exact_filters.sql",
  prefixes: ["sessions.query_session_directory_exact_for("],
  grantSources: [{ path: "supabase/migrations/20261105062400_session_directory_exact_filters.sql", roles: ["bulls96_read_api"] }],
  functions: {
    [`sessions.query_session_directory_exact_for(text,${A12},boolean,text[],text[],text,text[],text,${T},${T},${T},${T},${T},text,text,integer,boolean,text,${T},${T})`]: { secdef: true, grants: ["bulls96_read_api"] },
  },
  replaces: {},
};
