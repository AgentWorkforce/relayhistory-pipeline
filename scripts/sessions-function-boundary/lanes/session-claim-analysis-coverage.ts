/**
 * Lane: source-backed relayfacts evidence coverage and the advisor's bounded live revision reader.
 * The migration replaces the two evidence writers and the claims reader without changing their ACLs, adds one
 * owner-only validation helper, and grants the new SECURITY DEFINER revision reader to service_role/runtime.
 */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261206194817_session_claim_analysis_coverage.sql";

export const sessionClaimAnalysisCoverage: LaneManifest = {
  lane: "session-claim-analysis-coverage",
  owner: "source-backed relayfacts claim coverage and live revision reader (slot 20261206194817)",
  migration: MIGRATION,
  prefixes: ["sessions.relayfacts_validate_coverage_", "sessions.coordination_advisor_analysis_revisions_"],
  grantSources: [{ path: MIGRATION, roles: ["service_role"] }],
  functions: {
    "sessions.relayfacts_validate_coverage_v1(jsonb)": { secdef: true, grants: [] },
    "sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb)": { secdef: true, grants: ["service_role"] },
  },
  replaces: {
    "sessions.relayfacts_insert_v1(text,text,jsonb)": { secdef: true, original: "supabase/migrations/20261105062080_memory_documents.sql" },
    "sessions.relayfacts_claims_insert_v1(text,text,jsonb)": { secdef: true, original: "supabase/migrations/20261105062150_relayfacts_claims.sql" },
    "sessions.relayfacts_claims_v1(text,text,text,text,timestamp with time zone,integer)": {
      secdef: true, original: "supabase/migrations/20261105062150_relayfacts_claims.sql",
    },
  },
};
