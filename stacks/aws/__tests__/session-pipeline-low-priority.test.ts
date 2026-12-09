import { describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  LOW_PRIORITY_AGE_ALARM_SECONDS,
  LOW_PRIORITY_DEFAULT_CONCURRENCY,
  MAX_RECEIVE_COUNT,
  SESSION_BRIEF_RESOURCES,
  SESSION_LOW_PRIORITY_RESOURCES,
  SESSION_PIPELINE_RESOURCES,
  assertSessionPipelineInputs,
  lowPriorityMappingProps,
  lowPriorityQueueProps,
  sessionPipelineEnv,
  sessionPipelineFunctionProps,
  sessionPipelineNames,
} from "../session-pipeline.ts";
import { TRANSCRIPT_STAGE, assertTranscriptStorePlanContract } from "../transcript-store.ts";
import { lambdaEnv } from "../../../src/session-pipeline/lambda.ts";
import { formatPlanLines } from "alchemy/Cli/LoggingCli";

// Synthetic identifiers only.
const accountId = "111111111111", region = "us-east-1", stage = "aws-synthetic";
const ROLE = `arn:aws:iam::${accountId}:role/synthetic-pipeline`;
const names = sessionPipelineNames(stage, accountId, region);
const bucket = `96bulls-${stage}-transcripts-${accountId}`;

const refusedBy = (v: unknown) => {
  try { assertSessionPipelineInputs(v, (w: string) => { throw new Error(w); }); return ""; } catch (e) { return (e as Error).message; }
};

describe("sessionPipeline.lowPriorityQueue: input", () => {
  it("accepts { enabled, maxConcurrency 2-10 } and refuses anything else", () => {
    expect(refusedBy({ lowPriorityQueue: { enabled: false } })).toBe("");
    expect(refusedBy({ lowPriorityQueue: { enabled: true, maxConcurrency: 2 } })).toBe("");
    expect(refusedBy({ lowPriorityQueue: { enabled: true, maxConcurrency: 10 } })).toBe("");
    expect(refusedBy({ lowPriorityQueue: {} })).toMatch(/lowPriorityQueue.enabled must be a boolean/);
    expect(refusedBy({ lowPriorityQueue: { enabled: "true" } })).toMatch(/lowPriorityQueue.enabled must be a boolean/);
    for (const bad of [1, 11, 2.5, "5"]) expect(refusedBy({ lowPriorityQueue: { enabled: true, maxConcurrency: bad } })).toMatch(/lowPriorityQueue.maxConcurrency must be an integer from 2 to 10/);
    expect(refusedBy({ lowPriorityQueue: { enabled: true, queueUrl: "x" } })).toMatch(/lowPriorityQueue.queueUrl is not a known setting/);
    for (const bad of [null, [], true]) expect(refusedBy({ lowPriorityQueue: bad })).toMatch(/lowPriorityQueue must be a plain object/);
  });

  it("the live lane's cap is unchanged: still 2-20", () => {
    expect(refusedBy({ maxConcurrency: 20, lowPriorityQueue: { enabled: true } })).toBe("");
    expect(refusedBy({ maxConcurrency: 21, lowPriorityQueue: { enabled: true } })).toMatch(/maxConcurrency must be an integer from 2 to 20/);
  });
});

describe("sessionPipeline.lowPriorityQueue: env and props", () => {
  const env = (p: Parameters<typeof sessionPipelineEnv>[0]["p"]) => sessionPipelineEnv({ stage, bucket, names, p }) as Record<string, string>;
  const fn = (p: Parameters<typeof sessionPipelineEnv>[0]["p"]) => sessionPipelineFunctionProps({ stage, accountId, region, p, tags: () => ({}), bucket });

  it("absent or disabled: the function's env and props are byte-identical", () => {
    const base = { searchIndex: true };
    expect(JSON.stringify(env({ ...base, lowPriorityQueue: { enabled: false, maxConcurrency: 3 } }))).toBe(JSON.stringify(env(base)));
    expect(JSON.stringify(fn({ ...base, lowPriorityQueue: { enabled: false } }))).toBe(JSON.stringify(fn(base)));
    expect(JSON.stringify(env(base))).not.toContain("LOW_PRIORITY");
  });

  it("enabled: exactly one variable more, the low queue's URL, and the runtime reads it", () => {
    const off = env({ searchIndex: true }), on = env({ searchIndex: true, lowPriorityQueue: { enabled: true } });
    expect(Object.keys(on).filter((k) => !(k in off))).toEqual(["SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL"]);
    expect(on.SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL).toBe(names.lowQueueUrl);
    for (const k of Object.keys(off)) expect(on[k]).toBe(off[k]!);
    // AWS_REGION is supplied by the Lambda runtime, not the stack.
    expect(lambdaEnv({ ...on, AWS_REGION: region }).lowPriorityQueueUrl).toBe(names.lowQueueUrl);
    expect("lowPriorityQueueUrl" in lambdaEnv({ ...off, AWS_REGION: region })).toBe(false);
  });

  it("the mapping: its own small cap (default 5), disabled unless enabled", () => {
    const m = (p: Parameters<typeof sessionPipelineEnv>[0]["p"]) => lowPriorityMappingProps({ functionName: names.function, queueArn: names.lowQueueArn, p, tags: {} });
    expect(LOW_PRIORITY_DEFAULT_CONCURRENCY).toBe(5);
    expect(m({ lowPriorityQueue: { enabled: false } })).toMatchObject({ enabled: false, scalingConfig: { MaximumConcurrency: 5 }, eventSourceArn: names.lowQueueArn, functionResponseTypes: ["ReportBatchItemFailures"] });
    expect(m({ lowPriorityQueue: { enabled: true } })).toMatchObject({ enabled: true, scalingConfig: { MaximumConcurrency: 5 } });
    expect(m({ maxConcurrency: 20, lowPriorityQueue: { enabled: true, maxConcurrency: 3 } }).scalingConfig).toEqual({ MaximumConcurrency: 3 });
  });

  it("the queue: S3 never sends to it; only the pipeline role consumes and sends; TLS only; its own DLQ", () => {
    const q = lowPriorityQueueProps({ names, dlqArn: names.lowDlqArn, roleArn: ROLE, tags: {} });
    expect(q.queueName).toBe(`96bulls-${stage}-session-events-low`);
    expect(q.redrivePolicy).toEqual({ deadLetterTargetArn: names.lowDlqArn, maxReceiveCount: MAX_RECEIVE_COUNT });
    // Shorter than its DLQ's 14 days: SQS keeps the original enqueue time into the DLQ.
    expect(q.messageRetentionPeriod).toBe("7 days");
    const s = q.policy.Statement;
    expect(s.map((x) => x.Sid)).toEqual(["DenyInsecureTransport", "SessionPipelineConsumes"]);
    expect(JSON.stringify(q.policy)).not.toContain("s3.amazonaws.com");
    expect(s.every((x) => x.Resource === names.lowQueueArn)).toBe(true);
    expect(s[1]).toMatchObject({ Effect: "Allow", Principal: { AWS: ROLE } });
    expect(s[0]).toMatchObject({ Effect: "Deny", Principal: "*", Condition: { Bool: { "aws:SecureTransport": "false" } } });
  });
});

describe("sessionPipeline.lowPriorityQueue: the rendered stage", () => {
  const modulePath = fileURLToPath(new URL("../transcript-store.ts", import.meta.url));
  // Every provider mocked (as upload-inbox-infra.test.ts): each declared resource's props, in order, plus the return value.
  const script = `import { writeFileSync } from 'node:fs'; import { mock } from 'bun:test'; import * as E from 'effect/Effect';
    const acct='${accountId}', region='${region}'; const seen=[];
    const out=(name,p)=>({userName:p.userName,userArn:'arn:aws:iam::'+acct+':user/96bulls/'+p.userName,roleName:p.roleName,roleArn:'arn:aws:iam::'+acct+':role'+(p.path??'/')+(p.roleName??(p.functionName?name+'-role':name)),keyArn:'arn:aws:kms:'+region+':'+acct+':key/synthetic-'+name,keyId:'synthetic-'+name,bucketName:p.bucketName,trailName:p.trailName,functionName:p.functionName??name,functionArn:'arn:aws:lambda:'+region+':'+acct+':function:'+(p.functionName??name),queueArn:'arn:aws:sqs:'+region+':'+acct+':'+(p.queueName??name),ruleArn:'arn:aws:events:'+region+':'+acct+':rule/'+name,secretArn:'arn:aws:secretsmanager:'+region+':'+acct+':secret:'+name,uuid:'uuid-'+name,functionUrl:'https://synthetic.invalid/'});
    const f=(type)=>(name,props)=>{seen.push({type,name,props});return E.succeed(out(name,props??{}))};
    const ns=(...t)=>Object.fromEntries(t.map(x=>[x,f(x)]));
    mock.module('@alchemy.run/aws',()=>({IAM:ns('User','Role','Policy'),KMS:ns('Key','Alias'),S3:ns('Bucket'),CloudTrail:ns('Trail'),Budgets:ns('Budget'),Lambda:ns('Function','EventSourceMapping','Permission','Url','FunctionUrl'),SQS:ns('Queue'),SecretsManager:ns('Secret'),EventBridge:ns('Rule'),CloudWatch:ns('Alarm'),Logs:ns('LogGroup')}));
    const {transcriptStoreStage}=await import(${JSON.stringify(modulePath)});
    const gc='arn:aws:iam::'+acct+':role/synthetic-buffered-gc';
    const base={stage:'${stage}',accountId:acct,region,budgetUsd:1,budgetEmail:'test@example.invalid',tags:(c)=>({component:c})};
    const rep=(k,v)=>typeof v==='function'?'[fn]':v;
    const render=async(sp)=>{seen.length=0;const ret=await E.runPromise(transcriptStoreStage({...base,transcriptStore:{bufferedGcRoleArn:gc,sessionPipeline:sp}}));return JSON.stringify({resources:seen,ret},rep);};
    const res={
      absent:await render({searchIndex:true,maxConcurrency:20}),
      disabled:await render({searchIndex:true,maxConcurrency:20,lowPriorityQueue:{enabled:false}}),
      enabled:await render({searchIndex:true,maxConcurrency:20,lowPriorityQueue:{enabled:true,maxConcurrency:3}}),
    };
    writeFileSync(process.env.RENDER_OUTPUT, JSON.stringify(res));`;
  const dir = mkdtempSync(join(tmpdir(), "low-priority-render-"));
  let renders: Record<"absent" | "disabled" | "enabled", string>;
  try {
    const output = join(dir, "renders.json");
    const child = spawnSync(process.execPath, ["--eval", script], { encoding: "utf8", env: { PATH: process.env.PATH, RENDER_OUTPUT: output }, timeout: 120_000 });
    if (child.error) throw child.error;
    if (child.status !== 0) throw new Error(child.stderr || `render child exited with ${child.signal ?? child.status}`);
    renders = JSON.parse(readFileSync(output, "utf8"));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
  type Rendered = { resources: { type: string; name: string; props: Record<string, any> }[]; ret: Record<string, any> };
  const parsed = (k: keyof typeof renders) => JSON.parse(renders[k]) as Rendered;
  const low = new Set<string>(SESSION_LOW_PRIORITY_RESOURCES);

  it("absent: no low-priority resource, name, variable or output", () => {
    expect(renders.absent).not.toContain("session-events-low");
    expect(renders.absent).not.toContain("LOW_PRIORITY");
    expect(renders.absent).not.toContain("lowPriority");
  });

  it("disabled: exactly the low-priority resources are added, the mapping DISABLED; everything else is byte-identical", () => {
    const dis = parsed("disabled");
    expect(dis.resources.map((r) => r.name).filter((n) => low.has(n)).sort()).toEqual([...low].sort());
    expect(dis.resources.find((r) => r.name === "session-events-low-mapping")!.props).toMatchObject({ enabled: false, scalingConfig: { MaximumConcurrency: LOW_PRIORITY_DEFAULT_CONCURRENCY } });
    const { lowPriority, ...pipelineRet } = dis.ret.sessionPipeline;
    expect(lowPriority).toMatchObject({ queueUrl: names.lowQueueUrl });
    expect(JSON.stringify({ resources: dis.resources.filter((r) => !low.has(r.name)), ret: { ...dis.ret, sessionPipeline: pipelineRet } })).toBe(renders.absent);
  });

  it("disabled: the low queue keeps 7 days, its DLQ 14; both the DLQ and the backlog age are alarmed", () => {
    const props = (n: string) => parsed("disabled").resources.find((r) => r.name === n)!.props;
    expect(props("session-events-low").messageRetentionPeriod).toBe("7 days");
    expect(props("session-events-low-dlq").messageRetentionPeriod).toBe("14 days");
    expect(props("session-events-low-dlq-alarm")).toMatchObject({ MetricName: "ApproximateNumberOfMessagesVisible", Dimensions: [{ Name: "QueueName", Value: names.lowDlq }], Threshold: 0 });
    expect(props("session-events-low-age-alarm")).toMatchObject({ name: `${names.lowQueue}-backlog-age`, MetricName: "ApproximateAgeOfOldestMessage",
      Dimensions: [{ Name: "QueueName", Value: names.lowQueue }], Threshold: LOW_PRIORITY_AGE_ALARM_SECONDS, EvaluationPeriods: 3, ComparisonOperator: "GreaterThanThreshold" });
    expect(LOW_PRIORITY_AGE_ALARM_SECONDS).toBe(3600);
  });

  it("enabled: the mapping runs at its own cap, the env gains only the URL, and the live mapping stays at 20", () => {
    const off = parsed("absent"), on = parsed("enabled");
    const byName = (r: Rendered, n: string) => r.resources.find((x) => x.name === n)!.props;
    expect(byName(on, "session-events-low-mapping")).toMatchObject({ enabled: true, scalingConfig: { MaximumConcurrency: 3 } });
    expect(byName(on, "session-events-mapping").scalingConfig).toEqual({ MaximumConcurrency: 20 });
    expect(byName(on, "session-events-mapping")).toEqual(byName(off, "session-events-mapping"));
    // S3 still notifies only the live queue.
    expect(on.ret.sessionPipeline.notification).toEqual(off.ret.sessionPipeline.notification);
    const envOn = byName(on, "session-pipeline").env, envOff = byName(off, "session-pipeline").env;
    expect(envOn).toEqual({ ...envOff, SESSION_PIPELINE_LOW_PRIORITY_QUEUE_URL: names.lowQueueUrl });
  });

  it("the stack declares the low-priority resources only behind the declaration", () => {
    const src = readFileSync(new URL("../session-pipeline.ts", import.meta.url), "utf8");
    const ids = [...src.matchAll(/AWS\.(?:SQS\.Queue|Lambda\.EventSourceMapping|CloudWatch\.Alarm)\("(session-events-low[^"]*)"/g)].map((m) => m[1]!);
    expect(ids.sort()).toEqual([...low].sort());
    expect(src).toMatch(/declaresLowPriorityQueue\(i\.p\) \? yield\* sessionLowPriorityQueue\(/);
  });
});

describe("sessionPipeline.lowPriorityQueue: deploy plan contract", () => {
  const store = [
    "access-logs", "budget", "trail", "trail-key", "trail-key-alias", "trail-logs",
    "transcript-eraser", "transcript-reader", "transcript-srv-writer", "transcript-writer", "transcripts",
    "transcripts-key", "transcripts-key-alias",
  ];
  const all = [...store, ...SESSION_PIPELINE_RESOURCES];
  const withLow = [...all, ...SESSION_LOW_PRIORITY_RESOURCES];
  const h = (text: string) => createHash("sha256").update(text).digest("hex");
  const plan = (actions: Record<string, string>, resources: readonly string[] = withLow) => {
    const counts = new Map<string, number>();
    for (const [r, a] of Object.entries(actions)) if (resources.includes(r)) counts.set(a, (counts.get(a) ?? 0) + 1);
    const summary = counts.size ? `Plan: ${[...counts].map(([a, c]) => `${c} to ${a}`).join(", ")}` : "Plan: 0 changes";
    return `${summary}\n${resources.map((r) => `[${r}] ${actions[r] ?? "noop"}`).join("\n")}\n`;
  };
  /** Alchemy's rendering of the low mapping's block: a create's properties, or an update's changed lines. */
  const createBlock = (cap: string) => ["  properties:", "    batchSize: 10", "    enabled: false", "    scalingConfig:", `      MaximumConcurrency: ${cap}`];
  const updateBlock = (...changes: string[]) => ["  properties:", "    batchSize: 10", ...changes, "    scalingConfig:", "      MaximumConcurrency: 5"];
  const enable = ["  -   enabled: false", "  +   enabled: true"];
  const check = (compact: string, mapping?: string[]) => {
    const full = compact.split("\n").flatMap((l) => {
      if (!l.startsWith("[")) return [l];
      const m = /^\[session-events-low-mapping\] (create|update)$/.exec(l);
      return m ? [`  ${l}`, ...(mapping ?? (m[1] === "create" ? createBlock("5") : updateBlock(...enable)))] : [`  ${l}`];
    }).join("\n");
    return assertTranscriptStorePlanContract(compact, {
      detailedPlanText: full,
      provenanceText: JSON.stringify({
        schema: 1,
        stage: TRANSCRIPT_STAGE,
        outputs: { plan: { path: `docs/plans/${TRANSCRIPT_STAGE}.plan.txt`, sha256: h(compact) }, detailed: { path: `docs/plans/${TRANSCRIPT_STAGE}.plan.detailed.txt`, sha256: h(full) } },
        summary: compact.split("\n")[0],
      }),
    });
  };
  const creates = Object.fromEntries(SESSION_LOW_PRIORITY_RESOURCES.map((r) => [r, "create"]));

  it("rollout: the lane's resources are created (all, or the rest), alone or with a session pipeline update", () => {
    expect(check(plan(creates))).toBe("session low priority queue rollout");
    expect(check(plan({ "session-events-low-mapping": "create", "session-events-low-dlq-alarm": "create" }))).toBe("session low priority queue rollout");
    expect(check(plan({ ...creates, "session-pipeline": "update" }))).toBe("session low priority queue rollout");
    expect(check(plan({}))).toBe("post-apply");
  });

  it("update: only the mapping changes in place (enable, disable, cap), alone or with the env flip", () => {
    expect(check(plan({ "session-events-low-mapping": "update" }))).toBe("session low priority queue update");
    expect(check(plan({ "session-events-low-mapping": "update", "session-pipeline": "update" }))).toBe("session low priority queue update");
    for (const r of ["session-events-low", "session-events-low-dlq", "session-events-low-dlq-alarm", "session-events-low-age-alarm"]) {
      expect(() => check(plan({ [r]: "update" }))).toThrow(/low priority queue resources have an unsafe action combination/);
      expect(() => check(plan({ [r]: "update", "session-events-low-mapping": "update" }))).toThrow(/unsafe action combination/);
    }
    expect(() => check(plan({ ...creates, "session-events-low-mapping": "update" }))).toThrow(/unsafe action combination/);
  });

  // Plans rendered by the pinned Alchemy renderer itself (formatPlanLines, as the capture writes them), so the guard
  // is held to what a real plan of this mapping looks like, not to hand-written diff text.
  type Planned = { action: string; old?: unknown; props?: unknown };
  const mapping = (over: Record<string, unknown> = {}) => ({
    ...lowPriorityMappingProps({ functionName: names.function, queueArn: names.lowQueueArn, p: { lowPriorityQueue: { enabled: false } }, tags: { "96bulls:component": "session-pipeline" } }),
    ...over,
  });
  const rendered = (planned: Record<string, Planned>, resources: readonly string[] = withLow) => {
    const plan = {
      resources: Object.fromEntries(resources.map((r) => [r, {
        action: planned[r]?.action ?? "noop", resource: { LogicalId: r, FQN: r }, bindings: [], state: { props: planned[r]?.old ?? {} }, props: planned[r]?.props ?? {},
      }])),
      deletions: {},
    };
    return { compact: `${formatPlanLines(plan as never).join("\n")}\n`, detailed: `${formatPlanLines(plan as never, { detailed: true }).join("\n")}\n` };
  };
  const checkRendered = (r: { compact: string; detailed: string }) => assertTranscriptStorePlanContract(r.compact, {
    detailedPlanText: r.detailed,
    provenanceText: JSON.stringify({
      schema: 1,
      stage: TRANSCRIPT_STAGE,
      outputs: { plan: { path: `docs/plans/${TRANSCRIPT_STAGE}.plan.txt`, sha256: h(r.compact) }, detailed: { path: `docs/plans/${TRANSCRIPT_STAGE}.plan.detailed.txt`, sha256: h(r.detailed) } },
      summary: r.compact.split("\n")[0],
    }),
  });
  const update = (old: Record<string, unknown>, next: Record<string, unknown>) => rendered({ "session-events-low-mapping": { action: "update", old, props: next } });
  const createAt = (props: Record<string, unknown>) =>
    rendered(Object.fromEntries(SESSION_LOW_PRIORITY_RESOURCES.map((r) => [r, r === "session-events-low-mapping" ? { action: "create", props } : { action: "create", props: { name: r } }])));
  const cap = (n: unknown) => ({ scalingConfig: { MaximumConcurrency: n } });

  it("rendered plans: create at 5, enable at 5, disable, and a 5 -> 10 or 5 -> 2 cap change are accepted", () => {
    expect(createAt(mapping()).detailed).toContain("MaximumConcurrency: 5");
    expect(checkRendered(createAt(mapping()))).toBe("session low priority queue rollout");
    expect(checkRendered(createAt(mapping({ enabled: true, ...cap(10) })))).toBe("session low priority queue rollout");
    const enable = update(mapping(), mapping({ enabled: true }));
    expect(enable.detailed).toMatch(/\n {2}- {3}enabled: false\n {2}\+ {3}enabled: true\n/);
    expect(checkRendered(enable)).toBe("session low priority queue update");
    expect(checkRendered(update(mapping({ enabled: true }), mapping()))).toBe("session low priority queue update");
    expect(checkRendered(update(mapping({ enabled: true }), mapping({ enabled: true, ...cap(10) })))).toBe("session low priority queue update");
    expect(checkRendered(update(mapping(), mapping({ enabled: true, ...cap(2) })))).toBe("session low priority queue update");
  });

  it("rendered plans: the PLANNED cap must be one number within 2-10, whether changed, unchanged or removed", () => {
    // A changed cap outside 2-10.
    for (const bad of [20, 11, 1, 0, 5.5, -3])
      expect(() => checkRendered(update(mapping(), mapping({ ...cap(bad) })))).toThrow(/MaximumConcurrency .* is outside 2-10/);
    // (a) Enabling a mapping whose UNCHANGED cap is 20 (the provider forwards ScalingConfig on the enable update).
    const unchanged20 = update(mapping({ ...cap(20) }), mapping({ enabled: true, ...cap(20) }));
    expect(unchanged20.detailed).not.toMatch(/[+-] +MaximumConcurrency/);
    expect(() => checkRendered(unchanged20)).toThrow(/MaximumConcurrency 20 is outside 2-10/);
    // (b) Enabling a mapping that declares no cap at all.
    const { scalingConfig: _s, ...noCap } = mapping();
    expect(() => checkRendered(update(noCap, { ...noCap, enabled: true }))).toThrow(/must plan a scalingConfig object holding exactly MaximumConcurrency/);
    // (c) Removing the declared scalingConfig (two `-` lines).
    const removed = update(mapping({ enabled: true }), noCap);
    expect(removed.detailed).toMatch(/- {3}scalingConfig:\n {2}- {5}MaximumConcurrency: 5/);
    expect(() => checkRendered(removed)).toThrow(/must plan a scalingConfig object/);
    // A non-numeric cap, an extra scalingConfig key, a non-boolean or missing enabled.
    expect(() => checkRendered(update(mapping(), mapping({ ...cap("5") })))).toThrow(/MaximumConcurrency "5" is outside 2-10/);
    expect(() => checkRendered(update(mapping(), mapping({ scalingConfig: { MaximumConcurrency: 5, Other: 1 } })))).toThrow(/scalingConfig object holding exactly MaximumConcurrency/);
    expect(() => checkRendered(update(mapping(), mapping({ enabled: "true" })))).toThrow(/boolean enabled|may change only/);
    const { enabled: _e, ...noEnabled } = mapping();
    expect(() => checkRendered(update(mapping(), noEnabled))).toThrow(/boolean enabled \(found none\)/);
    // Create: the same planned-cap rule.
    expect(() => checkRendered(createAt(mapping({ ...cap(20) })))).toThrow(/MaximumConcurrency 20 is outside 2-10/);
    expect(() => checkRendered(createAt(noCap))).toThrow(/must plan a scalingConfig object/);
    // A key literally named "scalingConfig.MaximumConcurrency" is not the scalingConfig object the provider reads:
    // (a) an enabled create carrying only the dotted key; (b) an enable update swapping the nested cap 20 for it.
    const dotted = { ...noCap, enabled: true, "scalingConfig.MaximumConcurrency": 5 };
    const dottedCreate = createAt(dotted);
    expect(dottedCreate.detailed).toContain("    scalingConfig.MaximumConcurrency: 5");
    const oddKey = /properties hold a key with "\." or "\[": "scalingConfig\.MaximumConcurrency"/;
    expect(() => checkRendered(dottedCreate)).toThrow(oddKey);
    const dottedUpdate = update(mapping({ ...cap(20) }), dotted);
    expect(dottedUpdate.detailed).toMatch(/\+ {3}scalingConfig\.MaximumConcurrency: 5/);
    expect(() => checkRendered(dottedUpdate)).toThrow(oddKey);
    // Alongside a valid nested cap, and nested or bracketed anywhere, such a key is still refused.
    expect(() => checkRendered(update(mapping(), mapping({ enabled: true, "scalingConfig.MaximumConcurrency": 5 })))).toThrow(oddKey);
    expect(() => checkRendered(update(mapping(), mapping({ enabled: true, scalingConfig: { MaximumConcurrency: 5, "a.b": 1 } })))).toThrow(/key with "\." or "\[": "a\.b"/);
    expect(() => checkRendered(update(mapping(), mapping({ enabled: true, "functionResponseTypes[0]": "x" })))).toThrow(/key with "\." or "\[": "functionResponseTypes\[0\]"/);
    expect(() => checkRendered(createAt(mapping({ tags: { "a.b": "x" } })))).toThrow(/key with "\." or "\[": "a\.b"/);
    // The parse is typed, not a flattened path map: without the guard on such keys the dotted create still lacks
    // the scalingConfig object (control on the rule underneath).
    expect(() => checkRendered(createAt({ ...noCap, enabled: true }))).toThrow(/must plan a scalingConfig object holding exactly MaximumConcurrency/);
  });

  it("rendered plans: an update may change only enabled and the cap, compared path by path", () => {
    for (const over of [{ eventSourceArn: `${names.queueArn}` }, { functionName: "other" }, { batchSize: 100 }, { maximumBatchingWindow: "0 seconds" },
      { functionResponseTypes: [] }, { tags: { "96bulls:component": "other" } }, { tags: { "96bulls:component": "session-pipeline", owner: "x" } }])
      expect(() => checkRendered(update(mapping(), mapping({ enabled: true, ...over })))).toThrow(/may change only enabled and scalingConfig.MaximumConcurrency, not "/);
    // Nothing changed in the declared props: Alchemy renders "no declared property changes".
    const same = update(mapping(), mapping());
    expect(same.detailed).toContain("no declared property changes");
    expect(() => checkRendered(same)).toThrow(/declares no property changes/);
    // Text the renderer never emits is refused, not guessed at: a key planned twice (a forged second cap).
    expect(() => check(plan({ "session-events-low-mapping": "update" }), ["  properties:", "  -   enabled: false", "  +   enabled: true", "    scalingConfig:",
      "      MaximumConcurrency: 5", "  +     MaximumConcurrency: 20"])).toThrow(/planned properties cannot be read/);
  });

  it("refuses deletes and replacements, a partial resource list, and mixing with another phase or the store", () => {
    for (const action of ["delete", "replace"]) expect(() => check(plan({ "session-events-low": action }))).toThrow(/forbidden action/);
    expect(() => check(plan(creates, [...all, "session-events-low", "session-events-low-dlq"]))).toThrow(/missing resource session-events-low-mapping/);
    expect(() => check(plan({ ...creates, trail: "update" }))).toThrow(/separate reviewed phase/);
    expect(() => check(plan({ ...creates, "session-brief-schedule": "update" }, [...withLow, ...SESSION_BRIEF_RESOURCES]))).toThrow(/separate reviewed phase/);
  });

  // Pinned by scripts/aws-hardening-mutations.ts ("low priority queue phase: ..."): each mutant must turn one of these red.
  it("low priority phase: the rest of the plan must be noop or exactly a session pipeline update", () => {
    expect(check(plan({ ...creates, "session-pipeline": "update" }))).toBe("session low priority queue rollout");
    for (const r of ["session-events-dlq", "session-events-mapping", "session-reconcile-schedule"])
      expect(() => check(plan({ ...creates, [r]: "create" }))).toThrow(/low priority queue: rest must be noop or session pipeline update/);
    expect(() => check(plan({ "session-events-low-mapping": "update", "session-events-age-alarm": "create" }))).toThrow(/low priority queue: rest must be noop or session pipeline update/);
  });

  it("low priority phase: a pipeline grant in the rest may update only by the role-ARN cascade", () => {
    // The live lane's own queue (and the other role grants) may not ride along except as the role-ARN cascade.
    for (const grant of ["session-events", "session-pipeline-secret", "session-reconcile-continue"])
      expect(() => check(plan({ ...creates, "session-pipeline": "update", [grant]: "update" }))).toThrow(new RegExp(`${grant} updates without the role-ARN cascade`));
    expect(() => check(plan({ "session-events-low-mapping": "update", "session-pipeline": "update", "session-events": "update" }))).toThrow(/session-events updates without the role-ARN cascade/);
  });
});
