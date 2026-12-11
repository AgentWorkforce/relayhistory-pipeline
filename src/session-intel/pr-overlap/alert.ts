/**
 * Overlap alerts: when a pull request opens, compare it with every other open pull request in its repository and,
 * when the judge is confident they collide, warn once.
 *
 * Two triggers feed `checkOpened`: a session that ran `gh pr create` (relayfacts' created-PR facts) and a GitHub poll
 * for the pull requests no session saw. They share one record store, so a pull request is judged once and warned
 * about once whichever trigger reaches it first.
 *
 * Records (create-only, claim.ts), all under the later pull request's key:
 * - `verdict/<earlier>`: the judge's answer for that exact pair, reused so a pair is judged once. A changed best
 *   candidate is a different pair with its own verdict.
 *   The stored verdict is the only authority: losing its create defers to the stored one, and an answer that
 *   arrives after the deadline is dropped, never stored.
 * - `judge/<earlier>/lease/<n>` and `deliver/lease/<n>`: recoverable leases. Whoever creates the next numbered lease
 *   holds it until its `until`; anyone else finding a live lease stops (`judge-in-flight`, `delivery-in-flight`).
 *   A holder that fails leaves no result, so after LEASE_MS the next poll takes lease n+1 and tries again. So
 *   with storage working, one judge call per pair and one send per pull request are in flight at any moment,
 *   across minute boundaries and racing triggers alike.
 * - `delivered`: written only after Relaycast accepted the alert. If a send succeeds but this write fails, the next
 *   holder after LEASE_MS can send once more: the one duplicate this allows.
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
export const ALERT_VERSION = "pr-overlap-alert/3";
/**
 * How long a lease holds. Longer than anything its holder can still do after taking it: the tick's overlap budget
 * (hook.ts TICK_BUDGET_MS, 60 s) plus the judge's 30 s request timeout or the notifier's 10 s one, with margin.
 */
export const LEASE_MS = 120_000;
const MAX_LEASES = 64;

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
  | { status: "not-allowed" | "unknown-pr" | "late" | "partial" | "alone" | "below-cutoff" | "delivered-already" | "judge-in-flight" | "delivery-in-flight" | "out-of-time" }
  | { status: "judge-failed" | "judged-no"; p?: number }
  | { status: "warned" | "rate-limited" | "notify-failed"; alert: Alert; notify: NotifyOutcome };

export const alertKey = (repo: string, number: number) => `${repo.toLowerCase()}#${number}`;

/**
 * Whether `a` opened before `b`. GitHub times have second precision, so two pull requests opened in the same second
 * are ordered by number (a repository numbers them in creation order). Every "earlier" selection uses this, so a
 * same-second pair is compared exactly once, from the later number.
 */
export const openedBefore = (a: Pick<ForgePr, "number" | "createdAt">, b: Pick<ForgePr, "number" | "createdAt">): boolean => {
  const ta = Date.parse(a.createdAt), tb = Date.parse(b.createdAt);
  return ta < tb || (ta === tb && a.number < b.number);
};

/**
 * Takes the next numbered lease under `base` when none is live: true for the one creator, false while another
 * holder's lease is live or when a racer created it first. Leases are never deleted; an expired one is followed
 * by the next number.
 */
export async function takeLease(records: RecordStore, base: string, now: number): Promise<boolean> {
  for (let n = 0; n < MAX_LEASES; n++) {
    const held = await records.read(`${base}/lease/${n}`);
    if (held) { if (typeof held.until === "number" && held.until > now) return false; continue; }
    return records.create(`${base}/lease/${n}`, { until: now + LEASE_MS, at: new Date(now).toISOString() });
  }
  return false;
}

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
  for (const p of prs) if (p.filesComplete && openedBefore(p, b)) rarity.add(p);
  // Open when the later one opened: opened before it (ties by number) and not closed by then. Only complete file
  // lists are ranked, on either side: a partial one can neither score nor take the later PR's single warning.
  const open = prs.filter((p) => p.number !== b.number && p.filesComplete && openedBefore(p, b) && (p.closedAt === null || Date.parse(p.closedAt) > created));
  const top = best(b, open, rarity);
  if (!top) return { status: "alone" };
  if (top.score < CANDIDATE_CUTOFF) return { status: "below-cutoff" };
  const a = open.find((p) => p.number === top.number)!;
  const key = alertKey(opened.repo, b.number);
  if (await deps.records.read(`${key}/delivered`)) return { status: "delivered-already" };

  // One judge call per pair: the verdict if stored, else only the lease holder judges.
  const verdictKey = `${key}/verdict/${a.number}`;
  let verdict = storedVerdict(await deps.records.read(verdictKey));
  if (!verdict) {
    if (signal.aborted) return { status: "out-of-time" };
    if (!(await takeLease(deps.records, `${key}/judge/${a.number}`, deps.now().getTime()))) return { status: "judge-in-flight" };
    verdict = storedVerdict(await deps.records.read(verdictKey));
    if (!verdict) {
      const fresh = await deps.judge(prompt(a, b, top.shared), signal);
      // A result that arrives after the deadline is dropped, never stored: the lease may have lapsed and another
      // holder may already be judging, so only an answer given inside the deadline can become the pair's verdict.
      if (signal.aborted) return { status: "out-of-time" };
      if (!fresh) return { status: "judge-failed" };
      const won = await deps.records.create(verdictKey, { version: ALERT_VERSION, earlier: a.number, p: fresh.p, why: fresh.why, score: top.score, via: opened.via, at: deps.now().toISOString() });
      // The stored verdict is the only authority: losing the create means another holder's answer is durable, and
      // that one decides, never this call's local answer. An unreadable winner warns no one.
      verdict = won ? fresh : storedVerdict(await deps.records.read(verdictKey));
      if (!verdict) return { status: "judge-failed" };
    }
  }
  if (verdict.p < WARN_AT) return { status: "judged-no", p: verdict.p };

  const alert: Alert = {
    repo: opened.repo,
    later: { number: b.number, url: b.url, title: b.title },
    earlier: { number: a.number, url: a.url, title: a.title },
    p: verdict.p, why: verdict.why, shared: top.shared.slice(0, 5), via: opened.via,
  };
  // One send per pull request in flight: only the lease holder sends, and it checks `delivered` again under it.
  if (signal.aborted) return { status: "out-of-time" };
  if (!(await takeLease(deps.records, `${key}/deliver`, deps.now().getTime()))) return { status: "delivery-in-flight" };
  if (await deps.records.read(`${key}/delivered`)) return { status: "delivered-already" };
  const sent = await deps.notify(alert, signal);
  if (sent.outcome !== "sent") return { status: sent.outcome === "rate-limited" ? "rate-limited" : "notify-failed", alert, notify: sent };
  await deps.records.create(`${key}/delivered`, { via: opened.via, earlier: a.number, at: deps.now().toISOString() });
  return { status: "warned", alert, notify: sent };
}

/** A stored verdict, or null when absent or malformed. */
function storedVerdict(r: Record<string, unknown> | null): Verdict | null {
  if (!r || typeof r.p !== "number" || !(r.p >= 0 && r.p <= 1) || typeof r.why !== "string") return null;
  return { p: r.p, why: r.why };
}
