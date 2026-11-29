import type { ForgeFacts } from "./types.ts";

export const isFullCommit = (sha: string): boolean => /^[0-9a-f]{40}$/u.test(sha);

/**
 * The forge describes one repository. Abbreviations resolve only against its full commit identities,
 * across branches, PRs and default-branch history together, never just the holder being credited.
 * Full hashes keep their identity even when the forge has no record of them.
 */
export function commitResolver(forge: ForgeFacts): (sha: string) => string | null {
  const full = new Set([
    ...forge.commits.flatMap((c) => [c.sha, ...(c.mergedBy ? [c.mergedBy] : []), ...(c.revertedBy ? [c.revertedBy] : []), ...(c.transitions ?? []).map((t) => t.by)]),
    ...forge.prs.flatMap((p) => [...(p.commits ?? []), ...(p.mergeCommit ? [p.mergeCommit] : [])]),
    ...(forge.branches ?? []).flatMap((b) => [...(b.commits ?? []), ...(b.landedBy ? [b.landedBy] : []), ...(b.landedMerge ? [b.landedMerge] : [])]),
  ].filter(isFullCommit));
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
    cache.set(sha, match);
    return match;
  };
}
