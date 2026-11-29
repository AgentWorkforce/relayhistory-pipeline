/**
 * The overlap warning as an Agent Relay person alert: a Relaycast DM whose `data.relay_alert` the desktop app turns
 * into a system notification (relay crates/relay-node delivery/person_alert.rs). The sender is the pipeline's own
 * agent identity; Relaycast suppresses self-sends and allows three alerts per ten minutes per sender and recipient.
 *
 * Never throws for HTTP or network failures: a warning that cannot be sent is an outcome, never a pipeline failure.
 * The token is read through the injected getter at send time and appears in no outcome or message.
 */
import type { Alert, NotifyOutcome } from "./alert.ts";

export const TITLE_MAX = 120;
export const TEXT_MAX = 600;

export interface RelayAlertDm { to: string; text: string; data: { relay_alert: { title: string; link: string } } }
export interface RelaycastNotifier {
  apiBase: string;
  recipient: string;
  token: () => string | undefined | Promise<string | undefined>;
  fetch?: typeof globalThis.fetch;
  timeoutMs?: number;
}

const clip = (s: string, max: number) => (s.length > max ? `${s.slice(0, max - 1)}…` : s);
const oneLine = (s: string) => s.replace(/\s+/gu, " ").trim();
const https = (u: string) => { try { return new URL(u).protocol === "https:"; } catch { return false; } };

export function alertDm(alert: Alert, recipient: string): RelayAlertDm {
  if (!https(alert.later.url)) throw new Error("overlap alert link must be https");
  const title = clip(oneLine(`Overlap: ${alert.repo} #${alert.later.number} may duplicate #${alert.earlier.number}`), TITLE_MAX);
  const text = clip([
    `#${alert.later.number} "${oneLine(alert.later.title)}" just opened while #${alert.earlier.number} "${oneLine(alert.earlier.title)}" is still open.`,
    oneLine(alert.why),
    alert.shared.length ? `Shared files: ${alert.shared.join(", ")}` : "",
    `${alert.later.url} vs ${alert.earlier.url}`,
  ].filter(Boolean).join("\n"), TEXT_MAX);
  return { to: recipient, text, data: { relay_alert: { title, link: alert.later.url } } };
}

export function relaycastNotify(cfg: RelaycastNotifier): (alert: Alert, signal?: AbortSignal) => Promise<NotifyOutcome> {
  if (!https(cfg.apiBase)) throw new Error("Relaycast API base must be https");
  const url = new URL("/v1/dm", cfg.apiBase).toString();
  const doFetch = cfg.fetch ?? globalThis.fetch;
  return async (alert, signal) => {
    let token: string | undefined;
    try { token = (await cfg.token())?.trim(); } catch { return { outcome: "failed" }; }
    if (!token) return { outcome: "failed" };
    try {
      const res = await doFetch(url, {
        method: "POST", redirect: "manual",
        signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(cfg.timeoutMs ?? 10_000)]) : AbortSignal.timeout(cfg.timeoutMs ?? 10_000),
        headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
        body: JSON.stringify(alertDm(alert, cfg.recipient)),
      });
      if (res.ok) return { outcome: "sent" };
      return { outcome: res.status === 429 ? "rate-limited" : "failed", status: res.status };
    } catch { return { outcome: "failed" }; }
  };
}
