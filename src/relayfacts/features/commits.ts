import type { ForgeFacts } from "./types.ts";

export const isFullCommit = (sha: string): boolean => /^[0-9a-f]{40}$/u.test(sha);

/**
 * Resolve against all full identities in this repository's forge, never just the branch being credited.
 * Full hashes retain their identity even when absent from the forge. Abbreviations need one match.
 */
export function commitResolver(forge: ForgeFacts): (sha: string) => string | null {
  const full = new Set([
    ...forge.commits.flatMap((c) => [c.sha, ...(c.revertedBy ? [c.revertedBy] : []), ...(c.transitions ?? []).map((t) => t.by)]),
    ...(forge.branches ?? []).flatMap((b) => b.commits ?? []),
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
