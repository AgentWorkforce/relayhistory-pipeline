/**
 * Overlap alerts: when a pull request opens, compare it with every other open pull request in its repository and,
 * when the judge is confident they collide, warn once.
 *
 * Two triggers feed `checkOpened`: a session that ran `gh pr create` (relayfacts' created-PR fact, usually within a
 * second of GitHub) and a GitHub poll for the pull requests no session saw. Both use the same dedupe key, so a pull
 * request is warned about at most once whichever trigger reaches it first.
 *
 * Pure: every effect (GitHub, the judge, the dedupe store, the notifier, the clock) is injected. Warnings run only
 * for workspaces the deployment allows; any other workspace returns `not-allowed` before anything is read.
 */
import { best, CANDIDATE_CUTOFF, Rarity, type PrView } from "./score.ts";
import { prompt, type Verdict } from "./judge.ts";

/** The judge's p at and above which a candidate is warned about: gpt-5.6-luna's 75% real point on the 291 backtest candidates. */
export const WARN_AT = 0.9;
/** A pull request found later than this after it opened is recorded, not warned about: the moment has passed. */
export const LATE_MS = 30 * 60_000;
export const ALERT_VERSION = "pr-overlap-alert/1";

export interface ForgePr extends PrView { url: string; createdAt: string; closedAt: string | null; filesComplete: boolean }
export interface OpenedPr {
  repo: string;
  number: number;
  /** When the trigger saw it open (the session's result time, or the poll time). */
  seenAt: string;
  via: "session" | "github";
  session?: { source: string; sessionId: string } | undefined;
}
export interface Alert {
  repo: string;
  later: { number: number; url: string; title: string };
  earlier: { number: number; url: string; title: string };
  p: number;
  why: string;
  shared: string[];
  via: OpenedPr["via"];
}
export type NotifyOutcome = { outcome: "sent" } | { outcome: "rate-limited" | "failed"; status?: number };
export interface AlertDeps {
  allowed(workspaceId: string): boolean;
  /** Open pull requests and recent history for one repository (history only feeds word rarity). */
  listPrs(repo: string): Promise<ForgePr[]>;
  judge(text: string): Promise<Verdict | null>;
  /** Records the key once, before the judge runs; false when it was already recorded (another trigger or poll got there first). */
  claim(key: string, record: Record<string, unknown>): Promise<boolean>;
  notify(alert: Alert): Promise<NotifyOutcome>;
  now(): Date;
}
export type CheckOutcome =
  | { status: "not-allowed" | "unknown-pr" | "late" | "partial" | "alone" | "below-cutoff" | "duplicate" }
  | { status: "judge-failed" | "judged-no"; p?: number }
  | { status: "warned"; alert: Alert; notify: NotifyOutcome };

export const alertKey = (repo: string, number: number) => `${repo.toLowerCase()}#${number}`;

export async function checkOpened(opened: OpenedPr, workspaceId: string, deps: AlertDeps): Promise<CheckOutcome> {
  if (!deps.allowed(workspaceId)) return { status: "not-allowed" };
  const prs = await deps.listPrs(opened.repo);
  const b = prs.find((p) => p.number === opened.number);
  if (!b) return { status: "unknown-pr" };
  const now = deps.now().getTime();
  if (now - Date.parse(b.createdAt) > LATE_MS) return { status: "late" };
  if (!b.filesComplete) return { status: "partial" };
  const created = Date.parse(b.createdAt);
  const rarity = new Rarity();
  // Only complete file lists teach rarity: a history still filling (github.ts BACKFILL_PER_CALL) is left out.
  for (const p of prs) if (p.filesComplete && Date.parse(p.createdAt) < created) rarity.add(p);
  // Open when the later one opened: created before it and not closed by then.
  const open = prs.filter((p) => p.number !== b.number && Date.parse(p.createdAt) < created && (p.closedAt === null || Date.parse(p.closedAt) > created));
  const top = best(b, open, rarity);
  if (!top) return { status: "alone" };
  if (top.score < CANDIDATE_CUTOFF) return { status: "below-cutoff" };
  const a = open.find((p) => p.number === top.number)!;
  // Claim before judging: each pull request is judged at most once and warned about at most once, even when both
  // triggers and every poll inside LATE_MS reach it. A judge failure therefore loses that one warning, never repeats it.
  if (!(await deps.claim(alertKey(opened.repo, b.number), { version: ALERT_VERSION, earlier: a.number, score: top.score, via: opened.via, at: new Date(now).toISOString() })))
    return { status: "duplicate" };
  const verdict = await deps.judge(prompt(a, b, top.shared));
  if (!verdict) return { status: "judge-failed" };
  if (verdict.p < WARN_AT) return { status: "judged-no", p: verdict.p };
  const alert: Alert = {
    repo: opened.repo,
    later: { number: b.number, url: b.url, title: b.title },
    earlier: { number: a.number, url: a.url, title: a.title },
    p: verdict.p, why: verdict.why, shared: top.shared.slice(0, 5), via: opened.via,
  };
  return { status: "warned", alert, notify: await deps.notify(alert) };
}
