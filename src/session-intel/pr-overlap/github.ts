/**
 * GitHub reads for overlap alerts, through the existing GitHub App: an installation token minted from the app's
 * private key (read through the injected getter, never stored), then pull request lists and files. Read only.
 *
 * Budget: each call reads the newest page and the open list (two requests a repository); older history pages are
 * read again only hourly, and a pull request's files only when its `updated_at` changes. Thirteen repositories
 * polled every minute stay near 1,600 requests an hour, inside an installation's 5,000.
 */
import { createSign } from "node:crypto";
import type { ForgePr } from "./alert.ts";

export const API = "https://api.github.com";
/** Recent pull requests of any state: the open ones to compare with, and enough history to know what is rare. */
export const LISTED = 300;
const PAGE = 100;
/** GitHub lists at most 3000 files for one pull request; a longer list is incomplete and never warned about. */
const FILES_MAX = 3000;
export const HISTORY_TTL_MS = 60 * 60_000;
/**
 * Closed pull requests whose files one call may read from GitHub. The first poll of a repository would otherwise
 * read ~300 file lists inside the analysis tick's 300 s function timeout; instead history fills over a few polls
 * (the object store keeps it across cold starts), and until then those pull requests are marked incomplete and
 * left out of rarity. Open pull requests are always read: they are what is compared.
 */
export const BACKFILL_PER_CALL = 40;
export const REQUEST_TIMEOUT_MS = 10_000;

export interface GitHubAppConfig {
  appId: string;
  installationId: string;
  privateKey: () => string | Promise<string>;
  fetch?: typeof globalThis.fetch;
  now?: () => Date;
}
export type TokenSource = () => Promise<string>;

const b64 = (v: string | Buffer) => Buffer.from(v).toString("base64url");

export function appJwt(appId: string, privateKey: string, now: Date): string {
  const iat = Math.floor(now.getTime() / 1000) - 60;
  const body = `${b64(JSON.stringify({ alg: "RS256", typ: "JWT" }))}.${b64(JSON.stringify({ iat, exp: iat + 540, iss: appId }))}`;
  return `${body}.${createSign("RSA-SHA256").update(body).sign(privateKey, "base64url")}`;
}

export function installationToken(cfg: GitHubAppConfig): TokenSource {
  if (!/^\d+$/u.test(cfg.appId) || !/^\d+$/u.test(cfg.installationId)) throw new Error("GitHub App and installation ids must be numeric");
  const doFetch = cfg.fetch ?? globalThis.fetch, now = cfg.now ?? (() => new Date());
  let cached: { token: string; until: number } | null = null;
  return async () => {
    if (cached && now().getTime() < cached.until) return cached.token;
    const res = await doFetch(`${API}/app/installations/${cfg.installationId}/access_tokens`, {
      method: "POST", redirect: "manual", signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
      headers: { Authorization: `Bearer ${appJwt(cfg.appId, await cfg.privateKey(), now())}`, Accept: "application/vnd.github+json" },
    });
    if (res.status !== 201) throw new Error(`GitHub App token request refused (${res.status})`);
    const body = (await res.json()) as { token?: unknown; expires_at?: unknown };
    if (typeof body.token !== "string" || typeof body.expires_at !== "string") throw new Error("GitHub App token response malformed");
    cached = { token: body.token, until: Date.parse(body.expires_at) - 5 * 60_000 };
    return body.token;
  };
}

interface RawPr { number: number; html_url: string; title: string; body: string | null; created_at: string; updated_at: string; closed_at: string | null; state: string }

/** A closed pull request's files never change: kept across cold starts (claim.ts objectStoreFilesCache). Errors fall back to GitHub. */
export interface FilesCache {
  get(key: string): Promise<{ files: string[]; complete: boolean } | null>;
  put(key: string, value: { files: string[]; complete: boolean }): Promise<void>;
}

export function githubPrs(token: TokenSource, doFetch: typeof globalThis.fetch = globalThis.fetch, now: () => number = Date.now, closedFiles?: FilesCache): (repo: string) => Promise<ForgePr[]> {
  const fileCache = new Map<string, { updated: string; files: string[]; complete: boolean }>();
  const history = new Map<string, { at: number; prs: RawPr[] }>();
  const get = async <T>(path: string): Promise<T> => {
    const res = await doFetch(`${API}${path}`, { redirect: "manual", signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS), headers: { Authorization: `Bearer ${await token()}`, Accept: "application/vnd.github+json" } });
    if (!res.ok) throw new Error(`GitHub read refused (${res.status})`);
    return (await res.json()) as T;
  };
  const filesOf = async (repo: string, n: number) => {
    const files: string[] = [];
    for (let page = 1; files.length < FILES_MAX; page++) {
      const got = await get<Array<{ filename: string }>>(`/repos/${repo}/pulls/${n}/files?per_page=${PAGE}&page=${page}`);
      files.push(...got.map((f) => f.filename));
      if (got.length < PAGE) return { files, complete: true };
    }
    return { files, complete: false };
  };
  return async (repo) => {
    if (!/^[\w.-]+\/[\w.-]+$/u.test(repo)) throw new Error("repository must be owner/name");
    const raw = new Map<number, RawPr>();
    const old = history.get(repo.toLowerCase());
    const fresh = old && now() - old.at < HISTORY_TTL_MS;
    if (fresh) for (const p of old.prs) raw.set(p.number, p);
    const kept: RawPr[] = [];
    for (let page = 1; page <= (fresh ? 1 : LISTED / PAGE); page++) {
      const got = await get<RawPr[]>(`/repos/${repo}/pulls?state=all&sort=created&direction=desc&per_page=${PAGE}&page=${page}`);
      for (const p of got) { raw.set(p.number, p); kept.push(p); }
      if (got.length < PAGE) break;
    }
    if (!fresh) history.set(repo.toLowerCase(), { at: now(), prs: kept });
    for (let page = 1; ; page++) {
      const got = await get<RawPr[]>(`/repos/${repo}/pulls?state=open&per_page=${PAGE}&page=${page}`);
      for (const p of got) raw.set(p.number, p);
      if (got.length < PAGE) break;
      if (page * PAGE >= LISTED) throw new Error(`${repo}: ${LISTED} or more open pull requests; the comparison would be partial`);
    }
    const out: ForgePr[] = [];
    let backfill = BACKFILL_PER_CALL;
    // Open first, so the budget never starves what is compared.
    for (const p of [...raw.values()].sort((x, y) => Number(x.state === "closed") - Number(y.state === "closed"))) {
      const key = `${repo.toLowerCase()}#${p.number}`;
      let f = fileCache.get(key);
      if (!f || f.updated !== p.updated_at) {
        const kept = p.state === "closed" && closedFiles ? await closedFiles.get(key).catch(() => null) : null;
        if (!kept && p.state === "closed" && backfill-- <= 0) {
          out.push({ number: p.number, url: p.html_url, title: p.title, body: p.body ?? "", createdAt: p.created_at, closedAt: p.closed_at, files: [], filesComplete: false });
          continue;
        }
        f = { updated: p.updated_at, ...(kept ?? await filesOf(repo, p.number)) };
        fileCache.set(key, f);
        if (p.state === "closed" && closedFiles && !kept) await closedFiles.put(key, { files: f.files, complete: f.complete }).catch(() => {});
      }
      out.push({ number: p.number, url: p.html_url, title: p.title, body: p.body ?? "", createdAt: p.created_at, closedAt: p.closed_at, files: f.files, filesComplete: f.complete });
    }
    return out;
  };
}
