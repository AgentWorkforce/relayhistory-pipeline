import type { ForgeFacts } from "./types.ts";
import { requireCut, utcForge } from "./types.ts";

export const isFullCommit = (sha: string): boolean => /^[0-9a-f]{40}$/u.test(sha);

/**
 * The forge describes one repository. Abbreviations resolve only against its full commit identities,
 * across branches, PRs and default-branch history together, never just the holder being credited.
 * Full hashes keep their identity even when the forge has no record of them.
 */
export function commitResolver(forge: ForgeFacts, asOf: string): (sha: string) => string | null {
  // All identities participate in collision refusal. Positive abbreviation credit additionally needs
  // its own dated witness strictly before the cut; future or undated metadata cannot create old links.
  const repository = utcForge(forge), cut = requireCut(asOf, "commit identity cut");
  const full = new Set<string>(), witnessed = new Set<string>();
  const record = (sha: string | null | undefined, at: string | null | undefined) => {
    if (!sha || !isFullCommit(sha)) return;
    full.add(sha);
    if (at && at < cut) witnessed.add(sha);
  };
  for (const c of repository.commits) {
    record(c.sha, c.at);
    if (c.onDefaultBranch) record(c.sha, c.defaultAt);
    record(c.mergedBy, c.defaultAt);
    record(c.revertedBy, c.revertedAt);
    for (const t of c.transitions ?? []) {
      record(c.sha, t.at);
      record(t.by, t.at);
    }
  }
  for (const p of repository.prs) {
    // A PR's list is fixed at its dated merge, never at creation or a later seal.
    const at = p.state === "merged" && p.at < cut ? p.mergedAt : null;
    for (const sha of p.commits ?? []) record(sha, at);
    record(p.mergeCommit, at);
  }
  for (const b of repository.branches ?? []) {
    for (const sha of b.commits ?? []) record(sha, b.tipAt);
    record(b.landedBy, b.landed ? b.landedAt : null);
    record(b.landedMerge, b.landed ? b.landedAt : null);
  }
  const cache = new Map<string, string | null>();
  return (sha) => {
    if (isFullCommit(sha)) return sha;
    if (!/^[0-9a-f]{7,39}$/u.test(sha)) return null;
    if (cache.has(sha)) return cache.get(sha) ?? null;
    let match: string | null = null;
    for (const candidate of full) if (candidate.startsWith(sha)) {
      if (match !== null) { cache.set(sha, null); return null; }
      match = candidate;
    }
    const resolved = match !== null && witnessed.has(match) ? match : null;
    cache.set(sha, resolved);
    return resolved;
  };
}
