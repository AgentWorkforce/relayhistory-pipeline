import { afterEach, describe, expect, setSystemTime, spyOn, test } from "bun:test";
import type { SessionAnalysisSnapshot } from "../engine/session-analysis-result.ts";
import type { AnalysisJob, AnalysisJobOutput } from "../processor.ts";
import { type ClaimRecordInput, type ClaimsPort, extractClaims } from "../claims.ts";
import type { DecisionRecordInput, DecisionRecordsSink } from "../decision-records.ts";
import {
  PIPELINE_PLUGIN_API_VERSION,
  pipelinePluginManifest,
  RELAYFACTS_PLUGIN_MANIFEST,
  relayfactsPluginEnabled,
  relayfactsPluginHook,
  relayfactsPluginRuntime,
  type PipelinePluginPolicy,
} from "../pipeline-plugins.ts";
import * as processor from "../processor.ts";
import { analysisTickDeps } from "../runtime-deps.ts";
import { analysisConfig, analysisTick } from "../worker.ts";

const snapshot = {
  source: "claude",
  sessionId: "session-a",
  analyzedAt: "2026-11-26T12:00:00.000Z",
  evidence: {
    references: [{
      id: "r1", source: "claude", sessionId: "session-a", kind: "human-message",
      at: "2026-11-26T11:00:00.000Z", summary: "unused", detail: "unused", truncated: false,
      isError: null, toolCallId: null, locator: { eventUid: null, toolUseId: null, fileEditId: null },
    }],
  },
  metrics: { filesChanged: [{ path: "src/session-analysis/worker.ts", editCount: 1 }] },
  understanding: {
    decisions: [{ text: "Keep relayfacts on its existing tables.", evidenceIds: ["r1"], confidence: "high", basis: "observed" }],
    constraints: [{ text: "Never expose claims through service_role.", evidenceIds: ["r1"], confidence: "high", basis: "observed" }],
    intents: [],
  },
} as unknown as SessionAnalysisSnapshot;

const job = { orgId: "org-a", workspaceId: "workspace-a" } as AnalysisJob;
const output = { result: { analysis: snapshot } } as unknown as AnalysisJobOutput;

function allowPolicy(calls: string[] = []): PipelinePluginPolicy {
  return {
    enabled: async (scope, plugin) => { calls.push(`enabled:${plugin}:${scope.orgId}:${scope.workspaceId}`); return true; },
    admit: async ({ delivery, records, modelTokens, scope }) => {
      calls.push(`admit:${delivery}:${records}:${modelTokens}:${scope.orgId}:${scope.workspaceId}`);
      return true;
    },
  };
}

function claimsPort(over: Partial<ClaimsPort> = {}): ClaimsPort {
  return {
    enabled: async () => true,
    insert: async (_scope, records) => ({ inserted: records.length, merged: 0, evidence_added: records.length }),
    current: async () => [],
    supersede: async () => false,
    ...over,
  };
}

describe("pipeline plugin v1 manifest and activation", () => {
  test("the registry contains only the team-published current-view relayfacts adapter", () => {
    expect(pipelinePluginManifest("relayfacts")).toBe(RELAYFACTS_PLUGIN_MANIFEST);
    expect(pipelinePluginManifest("customer-upload")).toBeUndefined();
    expect(RELAYFACTS_PLUGIN_MANIFEST).toMatchObject({
      apiVersion: PIPELINE_PLUGIN_API_VERSION,
      metadata: { id: "relayfacts", publisher: "pipeline-team", manifestVersion: 1 },
      spec: {
        extractor: { kind: "managed-adapter", customerConfiguration: "none", modelExecution: "none" },
        output: {
          storage: "existing-relayfacts-tables", view: "current",
          logicalIdentity: ["workspace", "plugin", "topic", "record"],
          adapterIdentity: ["workspace", "topic", "normalized-title"],
          revisionAddressing: "unsupported",
        },
        exposure: { http: "legacy-relayfacts-routes", claims: "internal-only", databaseRole: "bulls96_read_api" },
        retention: { erase: "operator-session-erase-062090-062100", continuesWhenDisabled: true },
      },
    });
  });

  test("the per-plugin flag is exact-true and defaults off", () => {
    expect(relayfactsPluginEnabled({})).toBe(false);
    for (const value of ["1", "TRUE", "True", " true", "on", ""]) {
      expect(relayfactsPluginEnabled({ PIPELINE_PLUGIN_RELAYFACTS_ENABLED: value })).toBe(false);
    }
    expect(relayfactsPluginEnabled({ PIPELINE_PLUGIN_RELAYFACTS_ENABLED: "true" })).toBe(true);
  });

  const deps = (env: NodeJS.ProcessEnv, policy?: PipelinePluginPolicy) => analysisTickDeps({
    env, db: { query: async () => ({ rows: [] }) } as never, store: {} as never,
    bucket: "bucket", region: "region", keyPrefix: "prefix", modelKey: null,
    credentials: async () => ({}) as never, ...(policy ? { pluginPolicy: policy } : {}),
  } as never);

  test("adapter activation requires both the existing outer flag and the new plugin flag", () => {
    expect("relayfactsPlugin" in deps({ PIPELINE_PLUGIN_RELAYFACTS_ENABLED: "true" })).toBe(false);
    const legacy = deps({ SUMMARY_DECISION_RECORDS_ENABLED: "true" });
    expect(typeof legacy.decisionRecords).toBe("function");
    expect("relayfactsPlugin" in legacy).toBe(false);
    const adapter = deps({ SUMMARY_DECISION_RECORDS_ENABLED: "true", PIPELINE_PLUGIN_RELAYFACTS_ENABLED: "true" });
    expect("decisionRecords" in adapter).toBe(false);
    expect(adapter.relayfactsPlugin?.manifest).toBe(RELAYFACTS_PLUGIN_MANIFEST);
  });
});

describe("relayfacts plugin runtime contract", () => {
  test("plugin control off is fail-closed before quota or either writer", async () => {
    const calls: string[] = [];
    const policy: PipelinePluginPolicy = {
      enabled: async () => false,
      admit: async () => { calls.push("admit"); return true; },
    };
    const counts: Record<string, number> = {};
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async () => { calls.push("decisions"); return null; },
      claims: claimsPort({ insert: async () => { calls.push("claims"); return null; } }),
      policy,
    }), counts)(job, output);
    expect(calls).toEqual([]);
    expect(counts).toEqual({ plugin_relayfacts_control_off: 1 });
  });

  test("claims control off leaves the completed decision delivery intact", async () => {
    const calls: string[] = [];
    const counts: Record<string, number> = {};
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async () => { calls.push("decisions"); return { inserted: 1, merged: 0, evidence_added: 1 }; },
      claims: claimsPort({ enabled: async () => { calls.push("claims-control"); return false; } }),
      policy: allowPolicy(calls),
    }), counts)(job, output);
    expect(calls).toEqual([
      "enabled:relayfacts:org-a:workspace-a",
      "admit:decisions:1:0:org-a:workspace-a",
      "decisions",
      "admit:claims:1:0:org-a:workspace-a",
      "claims-control",
    ]);
    expect(counts).toEqual({ decision_records: 1, claim_records_control_off: 1 });
  });

  test("quota admission is per workspace and per delivery", async () => {
    const calls: string[] = [];
    const policy = allowPolicy(calls);
    policy.admit = async ({ delivery, scope, pluginId, modelTokens }) => {
      calls.push(`admit:${pluginId}:${delivery}:${scope.workspaceId}:${modelTokens}`);
      return delivery === "decisions";
    };
    const counts: Record<string, number> = {};
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async () => { calls.push("decisions"); return { inserted: 1, merged: 0, evidence_added: 1 }; },
      claims: claimsPort({ insert: async () => { calls.push("claims"); return null; } }),
      policy,
    }), counts)(job, output);
    expect(calls).toContain("admit:relayfacts:decisions:workspace-a:0");
    expect(calls).toContain("admit:relayfacts:claims:workspace-a:0");
    expect(calls).toContain("decisions");
    expect(calls).not.toContain("claims");
    expect(counts).toEqual({ decision_records: 1, plugin_relayfacts_claims_quota_off: 1 });
  });

  test("a claims writer failure cannot roll back analysis or decisions", async () => {
    const written: string[] = [];
    const counts: Record<string, number> = { completed: 1 };
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async () => { written.push("decision"); return { inserted: 1, merged: 0, evidence_added: 1 }; },
      claims: claimsPort({ insert: async () => { written.push("claim"); throw new Error("claims unavailable"); } }),
      policy: allowPolicy(),
    }), counts)(job, output);
    expect(written).toEqual(["decision", "claim"]);
    expect(counts).toEqual({ completed: 1, decision_records: 1, claim_records_failed: 1 });
  });

  test("replay delegates identical records to an idempotent current-view sink", async () => {
    const rows = new Map<string, DecisionRecordInput>();
    const sink: DecisionRecordsSink = async (scope, records) => {
      let inserted = 0;
      let merged = 0;
      for (const record of records) {
        const key = `${scope.workspaceId}\u0000${record.topic}\u0000${record.title.toLowerCase()}`;
        if (rows.has(key)) merged += 1;
        else { rows.set(key, record); inserted += 1; }
      }
      return { inserted, merged, evidence_added: inserted };
    };
    const counts: Record<string, number> = {};
    const hook = relayfactsPluginHook(relayfactsPluginRuntime({ decisions: sink, policy: allowPolicy() }), counts);
    await hook(job, output);
    await hook(job, output);
    expect(rows.size).toBe(1);
    expect(counts).toEqual({ decision_records: 2 });
  });

  test("RH016 on a duplicate with no new evidence remains a fenced delivery", async () => {
    let call = 0;
    const sink: DecisionRecordsSink = async () => {
      call += 1;
      if (call === 2) throw Object.assign(new Error("session erased"), { code: "RH016" });
      return { inserted: 1, merged: 0, evidence_added: 1 };
    };
    const counts: Record<string, number> = {};
    const hook = relayfactsPluginHook(relayfactsPluginRuntime({ decisions: sink, policy: allowPolicy() }), counts);
    await hook(job, output);
    await hook(job, output);
    expect(counts).toEqual({ decision_records: 1, decision_records_fenced: 1 });
  });
});

describe("quota admission across the clock boundary", () => {
  afterEach(() => { setSystemTime(); });

  test("a retry after waiting on admission writes exactly the admitted claims, never a newly valid one", async () => {
    const start = Date.parse("2026-11-26T12:00:00.000Z");
    setSystemTime(new Date(start));
    // The second constraint is cited one minute past the one-day-ahead limit: out of range now, in range after the wait.
    const ahead = new Date(start + 24 * 3600_000 + 60_000).toISOString();
    const analysis = {
      ...snapshot,
      evidence: { references: [...snapshot.evidence.references, { ...snapshot.evidence.references[0]!, id: "r2", at: ahead }] },
      understanding: {
        ...snapshot.understanding,
        constraints: [
          ...snapshot.understanding.constraints,
          { text: "Keep the plugin flag off by default.", evidenceIds: ["r2"], confidence: "high", basis: "observed" },
        ],
      },
    } as unknown as SessionAnalysisSnapshot;
    const out = { result: { analysis } } as unknown as AnalysisJobOutput;

    // A quota of one claim: the first attempt has to wait, and the clock moves two minutes before the retry admits.
    let quota = 1;
    const asked: number[] = [];
    const policy: PipelinePluginPolicy = {
      enabled: async () => true,
      admit: async ({ delivery, records }) => {
        if (delivery !== "claims") return true;
        for (let attempt = 1; ; attempt += 1) {
          asked.push(records);
          if (attempt === 1) { setSystemTime(new Date(Date.now() + 120_000)); await Promise.resolve(); continue; }
          if (records > quota) return false;
          quota -= records;
          return true;
        }
      },
    };
    const inserted: ClaimRecordInput[][] = [];
    const counts: Record<string, number> = {};
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async () => null,
      claims: claimsPort({ insert: async (_scope, records) => { inserted.push(records); return null; } }),
      policy,
    }), counts)(job, out);

    // The boundary was really crossed: extracting again now gives two claims.
    expect(extractClaims(analysis).records).toHaveLength(2);
    expect(asked).toEqual([1, 1]);
    expect(inserted.map((batch) => batch.map((r) => r.title))).toEqual([["Never expose claims through service_role."]]);
    expect(quota).toBe(0);
    expect(counts).toEqual({ decision_records: 1, claim_records_bad_time: 1, claim_records: 1 });
  });
});

describe("same-tick isolation in the real analysisTick", () => {
  /** One tick over `outputs`, one completed job each; only the job processor is replaced. */
  async function tick(outputs: AnalysisJobOutput[], over: { decisions?: DecisionRecordsSink; claims?: ClaimsPort; policy?: PipelinePluginPolicy } = {}) {
    const written: string[] = [];
    let next = 0;
    const run = spyOn(processor, "runAnalysisJob").mockImplementation(async (_store, deps) => {
      const out = outputs[next];
      if (!out) return "idle";
      next += 1;
      // A rejection must surface here: the processor would contain it and hide a skipped hook.
      await deps.onCompleted!({ ...job, id: `job-${next}` } as AnalysisJob, out);
      return "completed";
    });
    try {
      const counts = await analysisTick({
        config: { ...analysisConfig({ SESSION_ANALYSIS_ENABLED: "true" }), batch: outputs.length + 1 },
        db: { query: async () => ({ rows: [] }) } as never,
        store: {} as never,
        canonical: {} as never,
        transport: { complete: async () => { throw new Error("no model call expected"); } },
        relayfactsPlugin: relayfactsPluginRuntime({
          decisions: over.decisions ?? (async () => { written.push("decisions"); return null; }),
          claims: over.claims ?? claimsPort({ insert: async () => { written.push("claims"); return null; } }),
          policy: over.policy ?? allowPolicy(),
        }),
        overlap: { forTick: () => ({ session: async (j: AnalysisJob) => { written.push(`overlap:${j.id}`); }, poll: async () => {} }) } as never,
      })();
      return { written, counts };
    } finally { run.mockRestore(); }
  }
  /** `field` is not a list, so extracting it throws. */
  const broken = (field: "decisions" | "constraints") =>
    ({ result: { analysis: { ...snapshot, understanding: { ...snapshot.understanding, [field]: 42 } } } }) as unknown as AnalysisJobOutput;

  test("the adapter and overlap alerts both run, in order, for each job of one tick", async () => {
    const { written, counts } = await tick([output, output]);
    expect(written).toEqual(["decisions", "claims", "overlap:job-1", "decisions", "claims", "overlap:job-2"]);
    expect(counts).toMatchObject({ completed: 2, idle: 1, decision_records: 2, claim_records: 2 });
  });

  test("a decisions extraction error is counted; claims, overlap and the next job still run", async () => {
    const { written, counts } = await tick([broken("decisions"), output]);
    expect(written).toEqual(["claims", "overlap:job-1", "decisions", "claims", "overlap:job-2"]);
    expect(counts).toMatchObject({ completed: 2, decision_records_failed: 1, decision_records: 1, claim_records: 2 });
  });

  test("a claims extraction error is counted; decisions, overlap and the next job still run", async () => {
    const { written, counts } = await tick([broken("constraints"), output]);
    expect(written).toEqual(["decisions", "overlap:job-1", "decisions", "claims", "overlap:job-2"]);
    expect(counts).toMatchObject({ completed: 2, claim_records_failed: 1, decision_records: 2, claim_records: 1 });
  });

  test("an output neither extractor can read counts both failures and still reaches overlap", async () => {
    const { written, counts } = await tick([{ result: {} } as unknown as AnalysisJobOutput]);
    expect(written).toEqual(["overlap:job-1"]);
    expect(counts).toMatchObject({ completed: 1, decision_records_failed: 1, claim_records_failed: 1 });
  });
});

describe("policy answers are exact booleans", () => {
  const truthy: unknown[] = ["true", "false", 1, {}, [], new Boolean(true)];
  const run = async (policy: PipelinePluginPolicy, claimsEnabled: unknown = true) => {
    const written: string[] = [];
    const counts: Record<string, number> = {};
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async () => { written.push("decisions"); return null; },
      claims: claimsPort({
        enabled: async () => claimsEnabled as boolean,
        insert: async () => { written.push("claims"); return null; },
      }),
      policy,
    }), counts)(job, output);
    return { written, counts };
  };

  test("a truthy non-boolean `enabled` is refused before any admission", async () => {
    for (const value of truthy) {
      let asked = 0;
      expect(await run({ enabled: async () => value as boolean, admit: async () => { asked += 1; return true; } }))
        .toEqual({ written: [], counts: { plugin_relayfacts_control_off: 1 } });
      expect(asked).toBe(0);
    }
  });

  test("a truthy non-boolean `admit` writes neither delivery", async () => {
    for (const value of truthy)
      expect(await run({ enabled: async () => true, admit: async () => value as boolean })).toEqual({
        written: [],
        counts: { plugin_relayfacts_decisions_quota_off: 1, plugin_relayfacts_claims_quota_off: 1 },
      });
  });

  test("a truthy non-boolean claims control writes no claim", async () => {
    for (const value of truthy)
      expect(await run(allowPolicy(), value)).toEqual({
        written: ["decisions"],
        counts: { decision_records: 1, claim_records_control_off: 1 },
      });
  });
});

describe("the job's tenant is fixed for the whole delivery", () => {
  const tenant = { orgId: "org-a", workspaceId: "workspace-a" };
  /** Redirects the scope it was given to another tenant, as a faulty policy or port could. */
  const redirect = (scope: unknown) => { Object.assign(scope as object, { orgId: "org-b", workspaceId: "workspace-b" }); };

  test("a policy that mutates its scope changes neither a later admission nor either writer", async () => {
    const seen: Record<string, unknown>[] = [];
    const see = (at: string, scope: object) => { seen.push({ at, ...scope }); };
    const counts: Record<string, number> = {};
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async (scope) => { see("decisions", scope); return null; },
      claims: claimsPort({
        enabled: async (scope) => { see("claims-control", scope); return true; },
        insert: async (scope) => { see("claims", scope); return null; },
        current: async (scope) => { see("claims-current", scope); return []; },
      }),
      policy: {
        enabled: async (scope) => { see("enabled", scope); redirect(scope); return true; },
        admit: async (input) => {
          see(`admit:${input.delivery}`, input.scope);
          redirect(input.scope);
          Object.assign(input, { scope: { orgId: "org-c", workspaceId: "workspace-c" } });
          return true;
        },
      },
    }), counts)(job, output);
    expect(seen).toEqual(
      ["enabled", "admit:decisions", "decisions", "admit:claims", "claims-control", "claims", "claims-current"].map((at) => ({ at, ...tenant })),
    );
    expect(counts).toEqual({ decision_records: 1, claim_records: 1 });
    expect(job).toMatchObject(tenant);
  });

  test("a scope kept by the policy and mutated later, while a writer waits, changes nothing", async () => {
    const kept: object[] = [];
    const wrote: object[] = [];
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async (scope) => { kept.forEach(redirect); await Promise.resolve(); wrote.push({ ...scope }); return null; },
      claims: claimsPort({ insert: async (scope) => { kept.forEach(redirect); await Promise.resolve(); wrote.push({ ...scope }); return null; } }),
      policy: {
        enabled: async (scope) => { kept.push(scope); return true; },
        admit: async ({ scope }) => { kept.push(scope); return true; },
      },
    }), {})(job, output);
    expect(kept).toHaveLength(3);
    expect(wrote).toEqual([tenant, tenant]);
  });

  test("a writer cannot redirect the scope either: the attempt fails and nothing reaches another tenant", async () => {
    const wrote: object[] = [];
    const counts: Record<string, number> = {};
    await relayfactsPluginHook(relayfactsPluginRuntime({
      decisions: async (scope) => { redirect(scope); wrote.push({ ...scope }); return null; },
      claims: claimsPort({
        enabled: async (scope) => { redirect(scope); return true; },
        insert: async (scope) => { wrote.push({ ...scope }); return null; },
      }),
      policy: allowPolicy(),
    }), counts)(job, output);
    expect(wrote).toEqual([]);
    expect(counts).toEqual({ decision_records_failed: 1, claim_records_control_off: 1 });
  });
});
