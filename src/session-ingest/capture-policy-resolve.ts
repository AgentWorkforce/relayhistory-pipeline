/**
 * The capture policy of a user who uploaded without a bearer this service saw: a presigned direct upload (relay
 * upload inbox), or an admission inbox object written before the edge carried its judgment. relay-control answers it
 * on `POST <RELAYCONTROL_INTROSPECT_URL>/internal/v1/auth/capture-policy`, authenticated by the same service secret as
 * introspection (RELAYCONTROL_INTROSPECT_SECRET), never a user token:
 *
 *   request   {"members":[{"user":"<uuid>","org":"<uuid>"}]}
 *   response  {"members":[{"user","org","role","capture_policy"}]}   capture_policy as introspection serves it to
 *             that user's live role (null: no policy, or not a member)
 *
 * The answer is the caller's "new sessions only" time (capture-policy.ts capturePolicySince), or undefined when the
 * policy restricts nothing. Anything else throws: an older Control without the route (404), a member no longer in the
 * organization, an unreadable answer or a network failure. The consumer then retries the upload (the inbox keeps the
 * bytes); it never stores what it could not judge. Answers are cached briefly per (org, user).
 */
import { parseCapturePolicy } from "@rhc/auth/relaycontrol.ts";
import type { LedgerTenant } from "./ledger.ts";
import { capturePolicySince } from "./capture-policy.ts";

export const CAPTURE_POLICY_RESOLVE_PATH = "/internal/v1/auth/capture-policy";
const TTL_MS = 60_000;
const MAX_ENTRIES = 1_000;
const TIMEOUT_MS = 5_000;

export class CapturePolicyUnresolved extends Error {
  constructor(readonly reason: string) { super(`capture policy unresolved: ${reason}`); }
}

export function capturePolicyEndpoint(introspectUrl: string): string {
  const url = new URL(introspectUrl.trim());
  if (url.protocol !== "https:" && url.protocol !== "http:") throw new Error("RELAYCONTROL_INTROSPECT_URL must be an absolute http(s) URL");
  if (url.username || url.password || url.search || url.hash) throw new Error("RELAYCONTROL_INTROSPECT_URL must not contain credentials, query or fragment");
  return `${url.origin}${url.pathname.replace(/\/+$/, "")}${CAPTURE_POLICY_RESOLVE_PATH}`;
}

export function relaycontrolCapturePolicyResolver(opts: { url: string; secret: string; fetch?: typeof fetch; now?: () => number; timeoutMs?: number }): (tenant: LedgerTenant) => Promise<number | undefined> {
  if (!opts.secret?.trim()) throw new Error("RELAYCONTROL_INTROSPECT_SECRET is required");
  const endpoint = capturePolicyEndpoint(opts.url);
  const secret = opts.secret.trim();
  const doFetch = opts.fetch ?? ((...args: Parameters<typeof fetch>) => fetch(...args));
  const now = opts.now ?? Date.now;
  const cache = new Map<string, { sinceMs: number | undefined; expiresAt: number }>();
  return async (tenant) => {
    const key = JSON.stringify([tenant.orgId, tenant.userId]);
    const hit = cache.get(key);
    if (hit && hit.expiresAt > now()) return hit.sinceMs;
    let response: Response;
    try {
      response = await doFetch(endpoint, {
        method: "POST",
        headers: { authorization: `Bearer ${secret}`, "content-type": "application/json", accept: "application/json" },
        body: JSON.stringify({ members: [{ user: tenant.userId, org: tenant.orgId }] }),
        signal: AbortSignal.timeout(opts.timeoutMs ?? TIMEOUT_MS),
      });
    } catch (error) {
      const name = (error as { name?: string } | null)?.name;
      throw new CapturePolicyUnresolved(name === "TimeoutError" || name === "AbortError" ? "timeout" : "network_error");
    }
    if (!response.ok) { await response.body?.cancel().catch(() => {}); throw new CapturePolicyUnresolved(`status_${response.status}`); }
    let body: unknown;
    try { body = await response.json(); } catch { throw new CapturePolicyUnresolved("malformed"); }
    const members = (body as { members?: unknown } | null)?.members;
    const entry = Array.isArray(members) && members.length === 1 ? members[0] as Record<string, unknown> : undefined;
    if (!entry || entry.user !== tenant.userId || entry.org !== tenant.orgId) throw new CapturePolicyUnresolved("malformed");
    if (typeof entry.role !== "string") throw new CapturePolicyUnresolved("not_a_member");
    const policy = entry.capture_policy === null || entry.capture_policy === undefined ? undefined : parseCapturePolicy(entry.capture_policy);
    if (policy === null) throw new CapturePolicyUnresolved("malformed");
    const sinceMs = capturePolicySince({ role: entry.role, ...(policy ? { capturePolicy: policy } : {}) });
    if (cache.size >= MAX_ENTRIES) cache.delete(cache.keys().next().value!);
    cache.set(key, { sinceMs, expiresAt: now() + TTL_MS });
    return sinceMs;
  };
}
