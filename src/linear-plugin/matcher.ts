import type { SessionAnalysisSnapshot } from "../session-analysis/engine/session-analysis-result.ts";
import { issueKey, pullRequest, type LinearIssue, type PluginSettings } from "./contract.ts";

const MAX_CANDIDATES = 12;
export const MAX_MATCHES = 3;
const KEY = /(?<![\p{L}\p{N}])([A-Z][A-Z0-9]{0,15}-[1-9][0-9]{0,11})(?![\p{L}\p{N}])/gu;
const PR = /https:\/\/github\.com\/[A-Za-z0-9_.-]{1,100}\/[A-Za-z0-9_.-]{1,100}\/pull\/[1-9][0-9]{0,9}(?![A-Za-z0-9/])/gu;
const words = (title: string) => new Set(title.normalize("NFKC").toLowerCase().match(/[\p{L}\p{N}]{3,}/gu) ?? []);

export function ticketKeys(text: string): string[] {
  return [...new Set([...text.toUpperCase().matchAll(KEY)].map((match) => match[1]!))]
    .filter((key) => issueKey.safeParse(key).success).slice(0, MAX_CANDIDATES);
}

/** Only deterministic evidence references originating in this root session, never model claims. */
export function completionEvidence(
  snapshot: SessionAnalysisSnapshot, source: string, sessionId: string,
): { keys: string[]; pulls: string[] } {
  const keys = new Set<string>();
  const pulls = new Set<string>();
  for (const reference of snapshot.evidence.references) {
    if (reference.source !== source || reference.sessionId !== sessionId || reference.kind !== "human-message") continue;
    const text = `${reference.summary}\n${reference.detail ?? ""}`;
    for (const key of ticketKeys(text)) keys.add(key);
    for (const match of text.matchAll(PR))
      if (pullRequest.safeParse(match[0]).success) pulls.add(match[0]);
  }
  return { keys: [...keys].slice(0, MAX_CANDIDATES), pulls: [...pulls].slice(0, MAX_MATCHES) };
}

export const ticketAllowed = (ticket: LinearIssue, settings: PluginSettings): boolean =>
  !settings.optedOutIssues.includes(ticket.id) && !settings.optedOutTeams.includes(ticket.key.split("-")[0]!);

export function explicitMatches(
  candidates: { branch: string[]; explicit: string[]; linked: LinearIssue[] },
  tickets: LinearIssue[],
  settings: PluginSettings,
): LinearIssue[] {
  const indexed = new Map(tickets.map((ticket) => [ticket.key, ticket]));
  const keys = new Set([...candidates.explicit, ...candidates.branch]);
  const matched = [...candidates.linked];
  for (const key of keys) {
    const ticket = indexed.get(key);
    if (ticket) matched.push(ticket);
  }
  // All three sources are exact matches at confidence 1. The first three distinct, permitted issues win.
  return [...new Map(matched.map((ticket) => [ticket.id, ticket])).values()]
    .filter((ticket) => ticketAllowed(ticket, settings)).slice(0, MAX_MATCHES);
}

export function titleSuggestion(title: string, tickets: LinearIssue[], settings: PluginSettings):
  { ticket: LinearIssue; score: number } | undefined {
  const source = words(title);
  if (source.size < 2) return undefined;
  let best: { ticket: LinearIssue; score: number } | undefined;
  let tied = false;
  for (const ticket of tickets) {
    if (!ticketAllowed(ticket, settings)) continue;
    const target = words(ticket.title);
    const common = [...target].filter((word) => source.has(word)).length;
    if (common < 2) continue;
    const similarity = common / (source.size + target.size - common);
    if (similarity < 0.5) continue;
    if (!best || similarity > best.score) {
      best = { ticket, score: similarity };
      tied = false;
    } else if (similarity === best.score) tied = true;
  }
  return best && !tied ? { ...best, score: Math.min(best.score, 0.89) } : undefined;
}
