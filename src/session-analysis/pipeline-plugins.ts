import { APPROVAL_PREFERENCES_PLUGIN_MANIFEST } from "./approval-preferences-plugin.ts";
/**
 * Pipeline plugin runtime v1. Manifests are pipeline-team source artifacts in this release.
 * There is no customer manifest loader, prompt/schema input or arbitrary worker execution.
 *
 * Relayfacts is an adapter over the existing 062080/062090 decision records and 062150 claims.
 * It deliberately does not invent generic record history: the tables are current views, their UUIDs
 * are row identities rather than revisions, and erase/fencing remains owned by 062090/062100.
 */
import { type ClaimsPort, deliverClaims, prepareClaims } from "./claims.ts";
import {
  type DecisionRecordInput,
  type DecisionRecordsSink,
  extractDecisionRecords,
  stampEvidenceCoverage,
} from "./decision-records.ts";
import type { AnalysisJob, AnalysisJobOutput } from "./processor.ts";

export const PIPELINE_PLUGIN_API_VERSION = "pipeline.relayhistory.dev/v1alpha1" as const;
export const RELAYFACTS_PLUGIN_ID = "relayfacts" as const;

export interface RelayfactsPluginManifest {
  apiVersion: typeof PIPELINE_PLUGIN_API_VERSION;
  kind: "PipelinePlugin";
  metadata: {
    id: string;
    publisher: "pipeline-team";
    manifestVersion: number;
  };
  spec: {
    input: {
      source: "completed-session-analysis";
      workspaceBinding: "job";
    };
    extractor: {
      kind: "managed-adapter";
      implementation: string;
      customerConfiguration: "none";
      modelExecution: "none";
    };
    output: {
      storage: "existing-relayfacts-tables";
      view: "current";
      logicalIdentity: readonly ["workspace", "plugin", "topic", "record"];
      adapterIdentity: readonly ["workspace", "topic", "normalized-title"];
      revisionAddressing: "unsupported";
    };
    exposure: {
      http: "legacy-relayfacts-routes";
      mcp: "legacy-relayfacts-tools";
      claims: "internal-only";
      databaseRole: "bulls96_read_api";
    };
    retention: {
      erase: "operator-session-erase-062090-062100";
      continuesWhenDisabled: true;
    };
  };
}

/** The relayfacts v1 manifest. `satisfies` makes the source artifact the schema boundary. */
export const RELAYFACTS_PLUGIN_MANIFEST = Object.freeze({
  apiVersion: PIPELINE_PLUGIN_API_VERSION,
  kind: "PipelinePlugin",
  metadata: {
    id: RELAYFACTS_PLUGIN_ID,
    publisher: "pipeline-team",
    manifestVersion: 1,
  },
  spec: {
    input: {
      source: "completed-session-analysis",
      workspaceBinding: "job",
    },
    extractor: {
      kind: "managed-adapter",
      implementation: "relayfacts-current-view-v1",
      customerConfiguration: "none",
      modelExecution: "none",
    },
    output: {
      storage: "existing-relayfacts-tables",
      view: "current",
      logicalIdentity: ["workspace", "plugin", "topic", "record"],
      adapterIdentity: ["workspace", "topic", "normalized-title"],
      revisionAddressing: "unsupported",
    },
    exposure: {
      http: "legacy-relayfacts-routes",
      mcp: "legacy-relayfacts-tools",
      claims: "internal-only",
      databaseRole: "bulls96_read_api",
    },
    retention: {
      erase: "operator-session-erase-062090-062100",
      continuesWhenDisabled: true,
    },
  },
} as const satisfies RelayfactsPluginManifest);

export type PipelinePluginManifest = RelayfactsPluginManifest | typeof APPROVAL_PREFERENCES_PLUGIN_MANIFEST;
export type PipelinePluginId = "relayfacts" | "approval-preferences";

const MANIFESTS: ReadonlyMap<string, PipelinePluginManifest> = new Map<string, PipelinePluginManifest>([
  [RELAYFACTS_PLUGIN_ID, RELAYFACTS_PLUGIN_MANIFEST],
  ["approval-preferences", APPROVAL_PREFERENCES_PLUGIN_MANIFEST],
]);

/** Static registry only: unknown/customer-supplied manifests are not executable in v1. */
export function pipelinePluginManifest(id: string): PipelinePluginManifest | undefined {
  return MANIFESTS.get(id);
}

/** Per-plugin activation is exact-true and therefore defaults off. */
export function relayfactsPluginEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return env.PIPELINE_PLUGIN_RELAYFACTS_ENABLED === "true";
}

export type RelayfactsDelivery = "decisions" | "claims";
export interface PipelinePluginScope {
  readonly orgId: string;
  readonly workspaceId: string;
}

/**
 * The operator-owned policy boundary for a plugin in one workspace. Implementations provide the
 * rollout control and quota/model-spend decision; numeric limits intentionally do not live here.
 * Only an exact boolean true allows: any other result, or an error, is a fail-closed refusal for this plugin delivery only.
 */
export interface PipelinePluginPolicy {
  enabled(scope: PipelinePluginScope, pluginId: PipelinePluginId): Promise<boolean>;
  admit(input: {
    scope: PipelinePluginScope;
    pluginId: PipelinePluginId;
    delivery: RelayfactsDelivery | "approval-shadow";
    records: number;
    /** Relayfacts reuses the completed analysis and runs no plugin model. */
    modelTokens: 0;
  }): Promise<boolean>;
}

/** Used when activation was requested without an operator policy. */
export const denyPipelinePluginPolicy: PipelinePluginPolicy = Object.freeze({
  enabled: async () => false,
  admit: async () => false,
});

export interface RelayfactsPluginRuntime {
  manifest: typeof RELAYFACTS_PLUGIN_MANIFEST;
  decisions: DecisionRecordsSink;
  claims?: ClaimsPort;
  policy: PipelinePluginPolicy;
}

export function relayfactsPluginRuntime(input: {
  decisions: DecisionRecordsSink;
  claims?: ClaimsPort;
  policy?: PipelinePluginPolicy;
}): RelayfactsPluginRuntime {
  return {
    manifest: RELAYFACTS_PLUGIN_MANIFEST,
    decisions: input.decisions,
    ...(input.claims ? { claims: input.claims } : {}),
    policy: input.policy ?? denyPipelinePluginPolicy,
  };
}

/** The policy gets its own copy of the scope: whatever it does to it never reaches a later call or a writer. */
async function admitted(
  policy: PipelinePluginPolicy,
  input: Parameters<PipelinePluginPolicy["admit"]>[0],
): Promise<boolean> {
  try { return (await policy.admit({ ...input, scope: { ...input.scope } })) === true; }
  catch { return false; }
}

/**
 * One completion hook, two independent writer deliveries. The analysis is already committed before
 * this hook runs. Decisions are attempted first; a refused or failed delivery, extraction included,
 * is counted under the writer's existing keys and never skips the other delivery or a later hook.
 *
 * Each delivery extracts its records once, asks for admission of that many records, and writes
 * exactly those. Extraction reads the clock (claimObservedAt), so extracting again after a slow
 * admission could write more records than were admitted. RH016 and the claims control hold as in
 * the legacy hooks.
 *
 * The tenant is read from the job once and frozen: both admissions and both writers use it, and a
 * policy callback only ever sees a copy.
 */
export function relayfactsPluginHook(
  runtime: RelayfactsPluginRuntime,
  counts: Record<string, number>,
): (job: AnalysisJob, output: AnalysisJobOutput) => Promise<void> {
  const bump = (key: string, n = 1) => { counts[key] = (counts[key] ?? 0) + n; };

  const deliverDecisions = async (scope: PipelinePluginScope, job: AnalysisJob, output: AnalysisJobOutput) => {
    try {
      const snapshot = output.result.analysis;
      const records: DecisionRecordInput[] = stampEvidenceCoverage(extractDecisionRecords(snapshot), snapshot, job.sourceRevision);
      if (records.length === 0) return;
      if (!(await admitted(runtime.policy, {
        scope, pluginId: RELAYFACTS_PLUGIN_ID, delivery: "decisions", records: records.length, modelTokens: 0,
      }))) {
        bump("plugin_relayfacts_decisions_quota_off");
        return;
      }
      await runtime.decisions(scope, records);
      bump("decision_records", records.length);
    } catch (e) {
      bump((e as { code?: unknown } | null)?.code === "RH016" ? "decision_records_fenced" : "decision_records_failed");
    }
  };

  const deliverAdmittedClaims = async (port: ClaimsPort, scope: PipelinePluginScope, job: AnalysisJob, output: AnalysisJobOutput) => {
    const prepared = prepareClaims(job, output, counts);
    if (!prepared || prepared.records.length === 0) return;
    if (await admitted(runtime.policy, {
      scope, pluginId: RELAYFACTS_PLUGIN_ID, delivery: "claims", records: prepared.records.length, modelTokens: 0,
    }))
      await deliverClaims(port, { ...prepared, scope }, counts);
    else bump("plugin_relayfacts_claims_quota_off");
  };

  return async (job, output) => {
    const scope: PipelinePluginScope = Object.freeze({ orgId: job.orgId, workspaceId: job.workspaceId });
    let enabled = false;
    try { enabled = (await runtime.policy.enabled({ ...scope }, RELAYFACTS_PLUGIN_ID)) === true; }
    catch { enabled = false; }
    if (!enabled) {
      bump("plugin_relayfacts_control_off");
      return;
    }
    await deliverDecisions(scope, job, output);
    if (runtime.claims) await deliverAdmittedClaims(runtime.claims, scope, job, output);
  };
}
