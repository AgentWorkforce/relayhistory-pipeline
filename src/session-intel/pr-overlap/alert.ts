/**
 * Overlap alerts: when a pull request opens, compare it with every other open pull request in its repository and,
 * when the judge is confident they collide, warn once.
 *
 * Two triggers feed `checkOpened`: a session that ran `gh pr create` (relayfacts' created-PR facts) and a GitHub poll
 * for the pull requests no session saw. They share one record store, so a pull request is judged once and warned
 * about once whichever trigger reaches it first.
 *
 * Records (create-only, claim.ts): `verdict` holds the judge's answer, so a second trigger or a later poll reuses it
 * instead of judging again; `attempt/<minute>` lets one sender try a delivery in a given minute; `delivered` is
 * written only after Relaycast accepted the alert. A refused or rate-limited delivery leaves no `delivered`, so the
 * next poll inside LATE_MS tries again. If a send succeeds but writing `delivered` fails, the next minute's poll
 * can send it once more: the one duplicate this allows.
 *
 * Every effect takes the caller's AbortSignal (one deadline for the whole tick, hook.ts); an aborted check stops at
 * the next step and is `out-of-time`. Pure: GitHub, the judge, the store, the notifier and the clock are injected.
 * Warnings run only for workspaces the deployment allows; any other workspace returns `not-allowed` before any read.
 */
import { best, CANDIDATE_CUTOFF, Rarity, type PrView } from "./score.ts";
import { prompt, type Verdict } from "./judge.ts";

/** The judge's p at and above which a candidate is warned about: gpt-5.6-luna's 75% real point on the 291 backtest candidates. */
export const WARN_AT = 0.9;
/** A pull request found later than this after it opened is not warned about (nor retried): the moment has passed. */
export const LATE_MS = 30 * 60_000;
export const ALERT_VERSION = "pr-overlap-alert/2";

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
export interface RecordStore {
  /** Creates the record once; false when it already exists. Throws on a store failure. */
  create(key: string, record: Record<string, unknown>): Promise<boolean>;
  /** The record, or null when absent. Throws on a store failure. */
  read(key: string): Promise<Record<string, unknown> | null>;
}
export interface AlertDeps {
  allowed(workspaceId: string): boolean;
  /** Open pull requests and recent history for one repository (history only feeds word rarity). */
  listPrs(repo: string, signal: AbortSignal): Promise<ForgePr[]>;
  judge(text: string, signal: AbortSignal): Promise<Verdict | null>;
  records: RecordStore;
  notify(alert: Alert, signal: AbortSignal): Promise<NotifyOutcome>;
  now(): Date;
}
export type CheckOutcome =
  | { status: "not-allowed" | "unknown-pr" | "late" | "partial" | "alone" | "below-cutoff" | "delivered-already" | "attempt-taken" | "out-of-time" }
  | { status: "judge-failed" | "judged-no"; p?: number }
  | { status: "warned" | "rate-limited" | "notify-failed"; alert: Alert; notify: NotifyOutcome };

export const alertKey = (repo: string, number: number) => `${repo.toLowerCase()}#${number}`;
const ATTEMPT_MS = 60_000;

export async function checkOpened(opened: OpenedPr, workspaceId: string, deps: AlertDeps, signal: AbortSignal): Promise<CheckOutcome> {
  if (!deps.allowed(workspaceId)) return { status: "not-allowed" };
  if (signal.aborted) return { status: "out-of-time" };
  const prs = await deps.listPrs(opened.repo, signal);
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
  const key = alertKey(opened.repo, b.number);
  if (await deps.records.read(`${key}/delivered`)) return { status: "delivered-already" };

  // Judged once: the first stored verdict wins; a racing judge's answer gives way to it.
  let verdict = storedVerdict(await deps.records.read(`${key}/verdict`), a.number);
  if (!verdict) {
    if (signal.aborted) return { status: "out-of-time" };
    const fresh = await deps.judge(prompt(a, b, top.shared), signal);
    if (!fresh) return { status: "judge-failed" };
    const record = { version: ALERT_VERSION, earlier: a.number, p: fresh.p, why: fresh.why, score: top.score, via: opened.via, at: new Date(now).toISOString() };
    verdict = (await deps.records.create(`${key}/verdict`, record)) ? fresh : storedVerdict(await deps.records.read(`${key}/verdict`), a.number) ?? fresh;
  }
  if (verdict.p < WARN_AT) return { status: "judged-no", p: verdict.p };

  const alert: Alert = {
    repo: opened.repo,
    later: { number: b.number, url: b.url, title: b.title },
    earlier: { number: a.number, url: a.url, title: a.title },
    p: verdict.p, why: verdict.why, shared: top.shared.slice(0, 5), via: opened.via,
  };
  if (signal.aborted) return { status: "out-of-time" };
  // One sender a minute: two triggers racing in the same minute send once; a failed minute is retried the next.
  if (!(await deps.records.create(`${key}/attempt/${Math.floor(now / ATTEMPT_MS)}`, { via: opened.via, at: new Date(now).toISOString() })))
    return { status: "attempt-taken" };
  const sent = await deps.notify(alert, signal);
  if (sent.outcome !== "sent") return { status: sent.outcome === "rate-limited" ? "rate-limited" : "notify-failed", alert, notify: sent };
  await deps.records.create(`${key}/delivered`, { via: opened.via, at: deps.now().toISOString() });
  return { status: "warned", alert, notify: sent };
}

/** A stored verdict for this same pair, or null (absent, malformed, or judged against a different earlier PR). */
function storedVerdict(r: Record<string, unknown> | null, earlier: number): Verdict | null {
  if (!r || r.earlier !== earlier || typeof r.p !== "number" || !(r.p >= 0 && r.p <= 1) || typeof r.why !== "string") return null;
  return { p: r.p, why: r.why };
}
