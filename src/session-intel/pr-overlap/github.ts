/**
 * GitHub reads for overlap alerts, through the existing GitHub App: an installation token minted from the app's
 * private key (read through the injected getter, never stored), then pull request lists and files. Read only.
 *
 * Files of a closed pull request never change, so they are cached for the life of the process; an open one's are
 * read again each time.
 */
import { createSign } from "node:crypto";
import type { ForgePr } from "./alert.ts";

export const API = "https://api.github.com";
/** Recent pull requests of any state: the open ones to compare with, and enough history to know what is rare. */
export const LISTED = 300;
const PAGE = 100;
/** GitHub lists at most 3000 files for one pull request; a longer list is incomplete and never warned about. */
const FILES_MAX = 3000;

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
      method: "POST", redirect: "manual",
      headers: { Authorization: `Bearer ${appJwt(cfg.appId, await cfg.privateKey(), now())}`, Accept: "application/vnd.github+json" },
    });
    if (res.status !== 201) throw new Error(`GitHub App token request refused (${res.status})`);
    const body = (await res.json()) as { token?: unknown; expires_at?: unknown };
    if (typeof body.token !== "string" || typeof body.expires_at !== "string") throw new Error("GitHub App token response malformed");
    cached = { token: body.token, until: Date.parse(body.expires_at) - 5 * 60_000 };
    return body.token;
  };
}

interface RawPr { number: number; html_url: string; title: string; body: string | null; created_at: string; closed_at: string | null; state: string }

export function githubPrs(token: TokenSource, doFetch: typeof globalThis.fetch = globalThis.fetch): (repo: string) => Promise<ForgePr[]> {
  const closedFiles = new Map<string, { files: string[]; complete: boolean }>();
  const get = async <T>(path: string): Promise<T> => {
    const res = await doFetch(`${API}${path}`, { redirect: "manual", headers: { Authorization: `Bearer ${await token()}`, Accept: "application/vnd.github+json" } });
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
    for (let page = 1; page <= LISTED / PAGE; page++) {
      const got = await get<RawPr[]>(`/repos/${repo}/pulls?state=all&sort=created&direction=desc&per_page=${PAGE}&page=${page}`);
      for (const p of got) raw.set(p.number, p);
      if (got.length < PAGE) break;
    }
    for (let page = 1; ; page++) {
      const got = await get<RawPr[]>(`/repos/${repo}/pulls?state=open&per_page=${PAGE}&page=${page}`);
      for (const p of got) raw.set(p.number, p);
      if (got.length < PAGE) break;
      if (page * PAGE >= LISTED) throw new Error(`${repo}: ${LISTED} or more open pull requests; the comparison would be partial`);
    }
    const out: ForgePr[] = [];
    for (const p of raw.values()) {
      const key = `${repo.toLowerCase()}#${p.number}`;
      const f = p.state === "closed" ? closedFiles.get(key) ?? await filesOf(repo, p.number) : await filesOf(repo, p.number);
      if (p.state === "closed") closedFiles.set(key, f);
      out.push({ number: p.number, url: p.html_url, title: p.title, body: p.body ?? "", createdAt: p.created_at, closedAt: p.closed_at, files: f.files, filesComplete: f.complete });
    }
    return out;
  };
}
