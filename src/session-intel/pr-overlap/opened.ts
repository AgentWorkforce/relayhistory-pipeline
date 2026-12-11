/**
 * The session trigger: pull requests a session opened, read from relayfacts' facts. relayfacts counts a PR as built
 * by the session only from the successful result of that session's own `gh pr create` call (features/extract.ts),
 * so a PR the session merely viewed or listed never triggers.
 */
import type { SessionFacts } from "../../relayfacts/features/types.ts";
import type { OpenedPr } from "./alert.ts";

const PR = /^https:\/\/github\.com\/([\w.-]+\/[\w.-]+)\/pull\/(\d{1,7})$/u;

export function openedBySession(facts: Pick<SessionFacts, "source" | "sessionId" | "built" | "analyzedAt">): OpenedPr[] {
  const out = new Map<string, OpenedPr>();
  for (const b of facts.built) {
    if (b.kind !== "pr" || !b.ref) continue;
    const m = PR.exec(b.ref.toLowerCase());
    if (!m) continue;
    const key = `${m[1]}#${m[2]}`;
    if (!out.has(key)) out.set(key, { repo: m[1]!, number: Number(m[2]), seenAt: b.at ?? facts.analyzedAt, via: "session", session: { source: facts.source, sessionId: facts.sessionId } });
  }
  return [...out.values()];
}
