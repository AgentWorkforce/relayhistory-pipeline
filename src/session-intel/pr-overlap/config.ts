/**
 * Overlap alerts from the environment. Absent OVERLAP_ALERTS_WORKSPACES (or empty) = no alerts anywhere, and nothing
 * else here is read. Set, every other value is required and checked at startup; a bad value refuses to start rather
 * than run half configured. Secrets come from `<NAME>` or `<NAME>_FILE` (shared/azure-blob-settings.ts envSecret),
 * read once at startup and never logged.
 *
 *   OVERLAP_ALERTS_WORKSPACES            workspace ids whose sessions and polls may warn (the allow-list)
 *   OVERLAP_ALERTS_POLL_WORKSPACE        the allowed workspace the GitHub poll warns under
 *   OVERLAP_ALERTS_REPOS                 owner/name list the poll reads
 *   OVERLAP_ALERTS_RECIPIENT             the Agent Relay person the warnings go to
 *   OVERLAP_ALERTS_RELAYCAST_API         https base of the Relaycast API
 *   OVERLAP_ALERTS_RELAYCAST_TOKEN[_FILE]  the pipeline sender agent's token
 *   GitHub, one of:
 *   OVERLAP_ALERTS_NANGO_CONNECTION_ID   the GitHub App's Nango connection (cloud's github-relay integration)
 *     OVERLAP_ALERTS_NANGO_PROVIDER_CONFIG_KEY  optional; default github-relay
 *     OVERLAP_ALERTS_NANGO_SECRET_KEY[_FILE]    the Nango secret key
 *   or OVERLAP_ALERTS_GITHUB_APP_ID, OVERLAP_ALERTS_GITHUB_INSTALLATION_ID
 *     OVERLAP_ALERTS_GITHUB_APP_KEY[_FILE]     the GitHub App's private key (PEM)
 *   OVERLAP_ALERTS_MODEL                 optional; default gpt-5.6-luna
 */
import type { ObjectStore } from "../../../packages/object-store/src/index.ts";
import type { AnalysisModelTransport } from "../../session-brief/engine/model.ts";
import { envSecret } from "../../shared/azure-blob-settings.ts";
import type { AlertDeps } from "./alert.ts";
import { objectStoreFilesCache, objectStoreRecords } from "./claim.ts";
import { githubPrs, installationToken, nangoInstallationToken } from "./github.ts";
import { MAX_POLL_REPOS, overlapTick, type OverlapTick } from "./hook.ts";
import { JUDGE_MODEL, modelJudge } from "./model-judge.ts";
import { relaycastNotify } from "./notify.ts";

export class OverlapAlertsConfigError extends Error {
  readonly code: string;
  constructor(code: string) { super(`overlap alerts refused: ${code}`); this.code = code; }
}
const refuse = (code: string): never => { throw new OverlapAlertsConfigError(code); };
const list = (v: string | undefined) => (v ?? "").split(",").map((s) => s.trim()).filter(Boolean);
const need = (env: NodeJS.ProcessEnv, name: string) => env[name]?.trim() || refuse(`${name.toLowerCase()}_missing`);

export type GitHubSource =
  | { kind: "nango"; connectionId: string; providerConfigKey: string; secretKey: string }
  | { kind: "app"; appId: string; installationId: string; appKey: string };
export interface OverlapAlertsSettings {
  workspaces: string[]; pollWorkspace: string; repos: string[]; recipient: string; relaycastApi: string; model: string;
  relaycastToken: string; github: GitHubSource;
}

export function overlapAlertsSettings(env: NodeJS.ProcessEnv): OverlapAlertsSettings | null {
  const workspaces = list(env.OVERLAP_ALERTS_WORKSPACES);
  if (!workspaces.length) return null;
  const pollWorkspace = need(env, "OVERLAP_ALERTS_POLL_WORKSPACE");
  if (!workspaces.includes(pollWorkspace)) refuse("overlap_alerts_poll_workspace_not_allowed");
  const repos = list(env.OVERLAP_ALERTS_REPOS);
  if (!repos.length || repos.some((r) => !/^[\w.-]+\/[\w.-]+$/u.test(r))) refuse("overlap_alerts_repos_invalid");
  // Each repository gets an equal slice of the poll's budget (hook.ts); more would make the slices too short.
  if (repos.length > MAX_POLL_REPOS) refuse("overlap_alerts_too_many_repos");
  const recipient = need(env, "OVERLAP_ALERTS_RECIPIENT");
  const relaycastApi = need(env, "OVERLAP_ALERTS_RELAYCAST_API");
  try { if (new URL(relaycastApi).protocol !== "https:") refuse("overlap_alerts_relaycast_api_not_https"); } catch (e) { if (e instanceof OverlapAlertsConfigError) throw e; refuse("overlap_alerts_relaycast_api_invalid"); }
  let github: GitHubSource;
  const connectionId = env.OVERLAP_ALERTS_NANGO_CONNECTION_ID?.trim();
  if (connectionId) {
    if (env.OVERLAP_ALERTS_GITHUB_APP_ID?.trim()) refuse("overlap_alerts_github_source_ambiguous");
    if (!/^[\w.:@-]{1,200}$/u.test(connectionId)) refuse("overlap_alerts_nango_connection_invalid");
    const providerConfigKey = env.OVERLAP_ALERTS_NANGO_PROVIDER_CONFIG_KEY?.trim() || "github-relay";
    if (!/^[\w.-]{1,100}$/u.test(providerConfigKey)) refuse("overlap_alerts_nango_provider_invalid");
    github = { kind: "nango", connectionId, providerConfigKey, secretKey: envSecret(env, "OVERLAP_ALERTS_NANGO_SECRET_KEY", "overlap_alerts_nango_secret_key", refuse) };
  } else {
    const appId = need(env, "OVERLAP_ALERTS_GITHUB_APP_ID"), installationId = need(env, "OVERLAP_ALERTS_GITHUB_INSTALLATION_ID");
    if (!/^\d+$/u.test(appId) || !/^\d+$/u.test(installationId)) refuse("overlap_alerts_github_ids_invalid");
    github = { kind: "app", appId, installationId, appKey: envSecret(env, "OVERLAP_ALERTS_GITHUB_APP_KEY", "overlap_alerts_github_app_key", refuse) };
  }
  return {
    workspaces, pollWorkspace, repos, recipient, relaycastApi, github,
    model: env.OVERLAP_ALERTS_MODEL?.trim() || JUDGE_MODEL,
    relaycastToken: envSecret(env, "OVERLAP_ALERTS_RELAYCAST_TOKEN", "overlap_alerts_relaycast_token", refuse),
  };
}

/** What the analysis tick runs: `forTick(counts)` gives that tick's session hook and poll under one deadline (hook.ts). */
export interface OverlapAlerts {
  forTick(counts: Record<string, number>): OverlapTick;
}

function githubToken(g: GitHubSource, doFetch: typeof globalThis.fetch) {
  return g.kind === "nango"
    ? nangoInstallationToken({ connectionId: g.connectionId, providerConfigKey: g.providerConfigKey, secretKey: () => g.secretKey, fetch: doFetch })
    : installationToken({ appId: g.appId, installationId: g.installationId, privateKey: () => g.appKey, fetch: doFetch });
}

/** The hook and poll for the analysis tick; null when overlap alerts are not configured. */
export function overlapAlertsFromEnv(env: NodeJS.ProcessEnv, ports: { store: ObjectStore; transport: AnalysisModelTransport | null; fetch?: typeof globalThis.fetch }): OverlapAlerts | null {
  const s = overlapAlertsSettings(env);
  if (!s) return null;
  if (!ports.transport) refuse("overlap_alerts_model_missing");
  const doFetch = ports.fetch ?? globalThis.fetch;
  const allowed = new Set(s.workspaces);
  const deps: AlertDeps = {
    allowed: (w) => allowed.has(w),
    listPrs: githubPrs(githubToken(s.github, doFetch), doFetch, Date.now, objectStoreFilesCache(ports.store)),
    judge: modelJudge(ports.transport!, s.model),
    records: objectStoreRecords(ports.store),
    notify: relaycastNotify({ apiBase: s.relaycastApi, recipient: s.recipient, token: () => s.relaycastToken, fetch: doFetch }),
    now: () => new Date(),
  };
  const pollState = { last: -Infinity };
  return { forTick: (counts) => overlapTick({ ...deps, repos: s.repos, pollWorkspace: s.pollWorkspace }, counts, pollState) };
}
