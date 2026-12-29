/** Shadow-only completion adapter. Control owns labels, scoring, derived storage and human reports.
 * No transcript, analysis result, requester note, predicted action or approval is sent or accepted here.
 */
import type { AnalysisJob } from "./processor.ts";
import type { PipelinePluginPolicy, PipelinePluginScope } from "./pipeline-plugins.ts";

export const APPROVAL_PREFERENCES_PLUGIN_ID = "approval-preferences" as const;
export const APPROVAL_PREFERENCES_PLUGIN_MANIFEST = Object.freeze({
  apiVersion: "pipeline.relayhistory.dev/v1alpha1",
  kind: "PipelinePlugin",
  metadata: { id: APPROVAL_PREFERENCES_PLUGIN_ID, publisher: "pipeline-team", manifestVersion: 1 },
  spec: {
    input: { source: "completed-session-analysis", workspaceBinding: "job" },
    extractor: { kind: "managed-adapter", implementation: "control-approval-shadow-v1", customerConfiguration: "none", modelExecution: "none" },
    output: { storage: "relay-control-derived-tables", view: "shadow-only", revisionAddressing: "unsupported" },
    exposure: { http: "relay-control-owner-report", mcp: "none", claims: "none", databaseRole: "none" },
    retention: { erase: "relay-control-source-cascade", continuesWhenDisabled: true },
  },
} as const);
export const APPROVAL_PREFERENCE_BATCH = 200;
export type ApprovalPreferencesPort = (scope: PipelinePluginScope, limit: number) => Promise<void>;
export interface ApprovalPreferencesRuntime { policy: PipelinePluginPolicy; sweep: ApprovalPreferencesPort }
export function approvalPreferencesPluginEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return env.PIPELINE_PLUGIN_APPROVAL_PREFERENCES_ENABLED === "true";
}

/** Static operator allowlist, no implicit all-workspaces mode. Invalid configuration disables the
 * whole plugin. A separate Control allowlist and organization check enforce the receiving boundary.
 */
export function approvalPreferencesRuntimeFromEnv(env: NodeJS.ProcessEnv, fetchImpl: typeof fetch = fetch): ApprovalPreferencesRuntime | null {
  if (!approvalPreferencesPluginEnabled(env)) return null;
  const token = env.APPROVAL_PREFERENCES_SERVICE_TOKEN;
  const rawUrl = env.APPROVAL_PREFERENCES_CONTROL_URL;
  const rawScopes = env.PIPELINE_PLUGIN_APPROVAL_PREFERENCES_SCOPES;
  if (!token || !rawUrl || !rawScopes) return null;
  const scopes = rawScopes.split(",").map(s => s.trim());
  const uuid = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
  if (!scopes.length || scopes.some(s => !new RegExp(`^${uuid}:${uuid}$`, "i").test(s))) return null;
  let url: URL;
  try { url = new URL(rawUrl); } catch { return null; }
  if (url.protocol !== "https:" || url.username || url.password || url.search || url.hash || url.pathname !== "/") return null;
  const allowed = new Set(scopes.map(s => s.toLowerCase()));
  const enabled = (scope: PipelinePluginScope) => allowed.has(`${scope.orgId}:${scope.workspaceId}`.toLowerCase());
  return {
    policy: {
      enabled: async (scope, plugin) => plugin === APPROVAL_PREFERENCES_PLUGIN_ID && enabled(scope),
      admit: async ({ scope, pluginId, delivery, records, modelTokens }) => pluginId === APPROVAL_PREFERENCES_PLUGIN_ID
        && delivery === "approval-shadow" && enabled(scope) && records === APPROVAL_PREFERENCE_BATCH && modelTokens === 0,
    },
    sweep: async (scope, limit) => {
      const response = await fetchImpl(new URL("/internal/v1/delegation/approval-preferences/sweep", url), {
        method: "POST", redirect: "error", signal: AbortSignal.timeout(5000),
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ org_id: scope.orgId, workspace_id: scope.workspaceId, limit }),
      });
      // Do not log a remote response or credential. A retry is harmless: Control commits
      // observations, predictions and its forward-only cursor in one transaction.
      await response.body?.cancel();
      if (!response.ok) throw new Error("approval_preference_sweep_unavailable");
    },
  };
}

/** At most one bounded sweep per workspace and four scopes per analysis tick. A failure is local
 * to this hook and never invalidates completed analysis or prevents a later completion hook.
 */
export function approvalPreferencesPluginHook(runtime: ApprovalPreferencesRuntime, counts: Record<string, number>) {
  const seen = new Set<string>();
  let attempts = 0;
  const bump = (key: string) => { counts[key] = (counts[key] ?? 0) + 1; };
  return async (job: Pick<AnalysisJob, "orgId" | "workspaceId">): Promise<void> => {
    const scope = Object.freeze({ orgId: job.orgId, workspaceId: job.workspaceId });
    const key = JSON.stringify([scope.orgId,scope.workspaceId]);
    if (seen.has(key) || attempts >= 4) return;
    seen.add(key);
    try {
      if (await runtime.policy.enabled({ ...scope }, APPROVAL_PREFERENCES_PLUGIN_ID) !== true) {
        bump("plugin_approval_preferences_control_off"); return;
      }
      if (await runtime.policy.admit({ scope: { ...scope }, pluginId: APPROVAL_PREFERENCES_PLUGIN_ID,
        delivery: "approval-shadow", records: APPROVAL_PREFERENCE_BATCH, modelTokens: 0 }) !== true) {
        bump("plugin_approval_preferences_quota_off"); return;
      }
      // Refused tenants do not consume the four admitted-sweep budget. Check
      // again after async policy callbacks so concurrent hook calls stay bounded.
      if (attempts >= 4) return;
      attempts++;
      await runtime.sweep(scope, APPROVAL_PREFERENCE_BATCH);
      bump("plugin_approval_preferences_swept");
    } catch { bump("plugin_approval_preferences_failed"); }
  };
}
