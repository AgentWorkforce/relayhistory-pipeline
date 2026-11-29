/**
 * W2 option (c), the read side (c2) (lander 6172c3a17a75 / 543802fb7722): an enrolled org's index-derived reads are
 * refused explicitly and terminally, never answered as an empty 200 and never as the fallback-eligible 501, whether or
 * not the org has a search state row or stale rows. A route calls assertOrgSearchServable after its operator fence
 * (which keeps precedence) and before any index or derived-fact read. Wiring into the routes belongs to the read API
 * (sessions-partial-canonical); no production route calls it yet.
 *
 * Trade-off for the rollout decision: while an org is enrolled, search, ordinary session event pages, output and digest
 * are unavailable for it (409 search_excluded), not degraded. The canonical, W2-gated partial path stays available.
 */
export class OrgSearchRefusal extends Error {
  constructor(
    readonly status: 409 | 503,
    readonly code: "search_excluded" | "backend_unavailable",
    readonly reason: "org_enrolled" | "enrollment_unavailable",
  ) {
    super(`${code}: ${reason}`);
    this.name = "OrgSearchRefusal";
  }
}

/**
 * Throws OrgSearchRefusal when `orgId`'s index-derived reads must not be served: 409 search_excluded / org_enrolled
 * (terminal: no retry, no History fallback), or 503 backend_unavailable / enrollment_unavailable when the enrollment
 * cannot be read (fail closed). Returns when the org is not enrolled.
 */
export async function assertOrgSearchServable(lookup: (orgId: string) => Promise<boolean>, orgId: string): Promise<void> {
  let enrolled: boolean;
  try {
    enrolled = await lookup(orgId);
  } catch {
    throw new OrgSearchRefusal(503, "backend_unavailable", "enrollment_unavailable");
  }
  if (enrolled) throw new OrgSearchRefusal(409, "search_excluded", "org_enrolled");
}
