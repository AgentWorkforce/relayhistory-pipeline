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
 *   OVERLAP_ALERTS_GITHUB_APP_ID, OVERLAP_ALERTS_GITHUB_INSTALLATION_ID
 *   OVERLAP_ALERTS_GITHUB_APP_KEY[_FILE] the GitHub App's private key (PEM)
 *   OVERLAP_ALERTS_MODEL                 optional; default gpt-5.6-luna
 */
import type { ObjectStore } from "../../../packages/object-store/src/index.ts";
import type { AnalysisModelTransport } from "../../session-brief/engine/model.ts";
import { envSecret } from "../../shared/azure-blob-settings.ts";
import type { AlertDeps } from "./alert.ts";
import { objectStoreClaim, objectStoreFilesCache } from "./claim.ts";
import { githubPrs, installationToken } from "./github.ts";
import { overlapPollTick, overlapSessionHook } from "./hook.ts";
import { JUDGE_MODEL, modelJudge } from "./model-judge.ts";
import { relaycastNotify } from "./notify.ts";

export class OverlapAlertsConfigError extends Error {
  readonly code: string;
  constructor(code: string) { super(`overlap alerts refused: ${code}`); this.code = code; }
}
const refuse = (code: string): never => { throw new OverlapAlertsConfigError(code); };
const list = (v: string | undefined) => (v ?? "").split(",").map((s) => s.trim()).filter(Boolean);
const need = (env: NodeJS.ProcessEnv, name: string) => env[name]?.trim() || refuse(`${name.toLowerCase()}_missing`);

export interface OverlapAlertsSettings {
  workspaces: string[]; pollWorkspace: string; repos: string[]; recipient: string; relaycastApi: string; model: string;
  relaycastToken: string; githubAppId: string; githubInstallationId: string; githubAppKey: string;
}

export function overlapAlertsSettings(env: NodeJS.ProcessEnv): OverlapAlertsSettings | null {
  const workspaces = list(env.OVERLAP_ALERTS_WORKSPACES);
  if (!workspaces.length) return null;
  const pollWorkspace = need(env, "OVERLAP_ALERTS_POLL_WORKSPACE");
  if (!workspaces.includes(pollWorkspace)) refuse("overlap_alerts_poll_workspace_not_allowed");
  const repos = list(env.OVERLAP_ALERTS_REPOS);
  if (!repos.length || repos.some((r) => !/^[\w.-]+\/[\w.-]+$/u.test(r))) refuse("overlap_alerts_repos_invalid");
  const recipient = need(env, "OVERLAP_ALERTS_RECIPIENT");
  const relaycastApi = need(env, "OVERLAP_ALERTS_RELAYCAST_API");
  try { if (new URL(relaycastApi).protocol !== "https:") refuse("overlap_alerts_relaycast_api_not_https"); } catch (e) { if (e instanceof OverlapAlertsConfigError) throw e; refuse("overlap_alerts_relaycast_api_invalid"); }
  const githubAppId = need(env, "OVERLAP_ALERTS_GITHUB_APP_ID"), githubInstallationId = need(env, "OVERLAP_ALERTS_GITHUB_INSTALLATION_ID");
  if (!/^\d+$/u.test(githubAppId) || !/^\d+$/u.test(githubInstallationId)) refuse("overlap_alerts_github_ids_invalid");
  return {
    workspaces, pollWorkspace, repos, recipient, relaycastApi, githubAppId, githubInstallationId,
    model: env.OVERLAP_ALERTS_MODEL?.trim() || JUDGE_MODEL,
    relaycastToken: envSecret(env, "OVERLAP_ALERTS_RELAYCAST_TOKEN", "overlap_alerts_relaycast_token", refuse),
    githubAppKey: envSecret(env, "OVERLAP_ALERTS_GITHUB_APP_KEY", "overlap_alerts_github_app_key", refuse),
  };
}

/** What the analysis tick runs: `session(counts)` is the per-job hook, `poll(counts)` once a tick. */
export interface OverlapAlerts {
  session(counts: Record<string, number>): ReturnType<typeof overlapSessionHook>;
  poll: ReturnType<typeof overlapPollTick>;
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
    listPrs: githubPrs(installationToken({ appId: s.githubAppId, installationId: s.githubInstallationId, privateKey: () => s.githubAppKey, fetch: doFetch }), doFetch, Date.now, objectStoreFilesCache(ports.store)),
    judge: modelJudge(ports.transport!, s.model),
    claim: objectStoreClaim(ports.store),
    notify: relaycastNotify({ apiBase: s.relaycastApi, recipient: s.recipient, token: () => s.relaycastToken, fetch: doFetch }),
    now: () => new Date(),
  };
  return { session: (counts) => overlapSessionHook({ ...deps, repos: s.repos }, counts), poll: overlapPollTick({ ...deps, repos: s.repos, workspaceId: s.pollWorkspace }) };
}
