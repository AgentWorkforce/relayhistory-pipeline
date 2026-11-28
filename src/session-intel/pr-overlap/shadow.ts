/**
 * One shadow pass (docs/session-intel-pr-overlap.md): scores each newly opened pull request once and records what a
 * warning would have said. It tells nobody. Its inputs are injected, so the pass itself has no network.
 */
import { best, CANDIDATE_CUTOFF, Rarity, type PrView, type Scored } from "./score.ts";
import { KEEP, PROMPT_VERSION, prompt, type Verdict } from "./judge.ts";

export interface LivePr extends PrView { createdAt: string; closedAt: string | null; filesComplete: boolean }
export interface Entry {
  format: "pr-overlap-shadow/1"; repo: string; pr: number; openedAt: string; seenAt: string;
  /** late: seen too long after opening to count as "when it opened"; partial: its files were not all listed. */
  status: "scored" | "late" | "partial" | "alone";
  top: Scored | null; candidate: boolean; prompt: string | null; verdict: Verdict | null;
  /** null: the judge was not run or gave no usable answer. Never read as "no". */
  wouldWarn: boolean | null;
}
export const LATE_MS = 30 * 60_000;

export interface Pass { repo: string; since: string; now: string; prs: LivePr[]; done: ReadonlySet<number>; judge: ((text: string) => Promise<Verdict | null>) | null; write: (e: Entry) => void }

export async function pass(o: Pass): Promise<number> {
  const prs = [...o.prs].sort((x, y) => (x.createdAt < y.createdAt ? -1 : x.createdAt > y.createdAt ? 1 : x.number - y.number));
  const rarity = new Rarity();
  let wrote = 0;
  for (const b of prs) {
    if (b.createdAt >= o.since && !o.done.has(b.number)) {
      const base = { format: "pr-overlap-shadow/1" as const, repo: o.repo, pr: b.number, openedAt: b.createdAt, seenAt: o.now, prompt: null, verdict: null };
      if (Date.parse(o.now) - Date.parse(b.createdAt) > LATE_MS) o.write({ ...base, status: "late", top: null, candidate: false, wouldWarn: null });
      else if (!b.filesComplete) o.write({ ...base, status: "partial", top: null, candidate: false, wouldWarn: null });
      else {
        // Open when b opened. One whose files are not all known can't be compared fairly, so it is left out.
        const open = prs.filter((a) => (a.createdAt < b.createdAt || (a.createdAt === b.createdAt && a.number < b.number)) && (a.closedAt === null || a.closedAt > b.createdAt) && a.filesComplete);
        const top = best(b, open, rarity), candidate = top !== null && top.score >= CANDIDATE_CUTOFF;
        const verdict = candidate && o.judge ? await o.judge(prompt(open.find((a) => a.number === top.number)!, b, top.shared)) : null;
        o.write({ ...base, status: top ? "scored" : "alone", top, candidate, prompt: candidate && o.judge ? PROMPT_VERSION : null, verdict, wouldWarn: !candidate ? false : verdict ? verdict.p >= KEEP : null });
      }
      wrote++;
    }
    rarity.add(b);
  }
  return wrote;
}
