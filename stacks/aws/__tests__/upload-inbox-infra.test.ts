import { describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { bucketNotificationConfiguration, sessionPipelineNames } from "../session-pipeline.ts";
import {
  assertTranscriptStoreInputs, srvWriterObjects, transcriptBucketPolicy, transcriptKeyPolicy,
  transcriptLifecycleRules, transcriptReaderPolicy, transcriptSrvWriterPolicy, transcriptWriterPolicy,
  TRANSCRIPT_ACCOUNT_ID, TRANSCRIPT_REGION, TRANSCRIPT_STAGE,
} from "../transcript-store.ts";
import {
  FENCE_AUTHORITY_MARKER_KEY, FENCE_AUTHORITY_ORG_MARKERS, UPLOAD_ADMISSION_FUNCTION_TIMEOUT_SECONDS, UPLOAD_ADMISSION_VISIBILITY_TIMEOUT_SECONDS, UPLOAD_INBOX_NOTIFICATION_ID,
  UPLOAD_INBOX_PREFIX, UPLOAD_INBOX_RESOURCES, UPLOAD_INBOX_SSE_ENV, desktopUploadPolicy, desktopUploadTrustPolicy, parseHistoryUploadDirectInfra,
  UPLOAD_ADMISSION_RESERVED_CONCURRENCY, assertUploadAdmissionInputs, uploadAdmissionBucketStatements, uploadAdmissionEnvironment,
  uploadAdmissionQueuePolicy, uploadAdmissionSecretPolicy, uploadInboxNames,
  PRESIGN_MAX_SIGNATURE_AGE_MS, presignIssuerUserName, uploadPresignIssuerPolicy,
  CONTROL_JOURNAL_BUCKET_SIDS, CONTROL_JOURNAL_KEY_SIDS, PRIVACY_JOURNAL_GLOB, controlJournalBucketStatements, controlJournalKeyStatement,
} from "../upload-inbox.ts";
import { CONTROL_FENCE_BUCKET_SIDS, CONTROL_FENCE_KEY_SIDS, controlFenceBucketStatements, controlFenceKeyStatements } from "../control-fence-authority-policy.ts";
import { UPLOAD_INBOX_SSE_VAR, uploadDirectConfig } from "../../../src/session-ingest/upload-admission.ts";
import { fenceAuthorityKey, fenceAuthorityStopKey, orgFenceAuthorityKey, s3LedgerKeys } from "../../../src/session-ingest/ledger-s3.ts";
import { TENANT_KEY_BASE } from "../tenants.ts";

// Synthetic identifiers only.
const accountId = "111111111111", region = "us-east-1", stage = "aws-synthetic";
const bucketName = `96bulls-${stage}-transcripts-${accountId}`, bucketArn = `arn:aws:s3:::${bucketName}`;
const keyArn = `arn:aws:kms:${region}:${accountId}:key/synthetic`, keyAlias = `alias/96bulls-${stage}-transcripts`;
const controlRoleArn = "arn:aws:iam::222222222222:role/synthetic-relay-control";
const eraserArn = `arn:aws:iam::${accountId}:user/96bulls/synthetic-eraser`;
const writerArn = `arn:aws:iam::${accountId}:user/96bulls/synthetic-writer`;
const readerArn = `arn:aws:iam::${accountId}:user/96bulls/synthetic-reader`;
const srvWriterArn = `arn:aws:iam::${accountId}:user/96bulls/synthetic-srv-writer`;
const pipelineRoleArn = `arn:aws:iam::${accountId}:role/synthetic-pipeline`;
const gcRoleArn = `arn:aws:iam::${accountId}:role/synthetic-buffered-gc`;
const u = uploadInboxNames(stage, accountId, region);
// The consumer's role is the one Alchemy's Lambda provider owns (a generated name): synthetic here.
const consumerRoleArn = `arn:aws:iam::${accountId}:role/synthetic-upload-admission-role`;
const roles = { uploadRoleArn: u.uploadRoleArn, consumerRoleArn };

const inboxKey = `${bucketArn}/96bulls/.upload-inbox/org-a/v1/ws=w1/u=abc/0001.json.zst`;
const sessionKey = `${bucketArn}/96bulls/org-a/v1/ws=w1/m=m1/h=claude/d=2026/11/11/s=s1/manifest.json`;
const srvKey = `${bucketArn}/96bulls/org-a/v1/ws=w1/m=srv_abc/h=claude/d=2026/11/11/s=s1/manifest.json`;
const admissionKey = `${bucketArn}/96bulls/.admission-inbox/org-a/v1/ws=w1/m=srv_abc/r=x/a=1.ndjson.zst`;

// A small evaluator for the statements these policies use (same-account, no SCPs).
type Statement = Record<string, any>;
const many = (v: any): any[] => (Array.isArray(v) ? v : [v]);
const glob = (p: string, v: string) => new RegExp("^" + p.replace(/[.+^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*").replaceAll("?", ".") + "$", "s").test(v);
function matches(s: Statement, action: string, resource: string, ctx: Record<string, string>) {
  if (s.Principal && s.Principal !== "*" && !many(s.Principal.AWS).includes(ctx["aws:PrincipalArn"])) return false;
  if (s.Action && !many(s.Action).some((p) => glob(p.toLowerCase(), action.toLowerCase()))) return false;
  if (s.NotAction && many(s.NotAction).some((p) => glob(p.toLowerCase(), action.toLowerCase()))) return false;
  if (s.Resource && !many(s.Resource).some((p) => glob(p, resource))) return false;
  if (s.NotResource && many(s.NotResource).some((p) => glob(p, resource))) return false;
  return Object.entries(s.Condition ?? {}).every(([op, entries]) => Object.entries(entries as object).every(([key, value]) => {
    const expected = many(value), actual = ctx[key];
    if (op === "StringLike") return actual !== undefined && expected.some((p) => glob(p, actual));
    if (op === "StringEquals" || op === "ArnEquals") return expected.includes(actual);
    if (op === "ArnNotEquals" || op === "StringNotEquals") return !expected.includes(actual);
    if (op === "Bool") return expected.includes(actual);
    if (op === "Null") return String(actual === undefined) === value;
    if (op === "StringNotEqualsIfExists") return actual === undefined || !expected.includes(actual);
    if (op === "NumericLessThan") return actual !== undefined && Number(actual) < Number(value);
    if (op === "NumericLessThanEquals") return actual !== undefined && Number(actual) <= Number(value);
    if (op === "StringNotLike") return actual === undefined || !expected.some((p) => glob(p, actual));
    if (op === "ForAnyValue:StringEquals") return expected.includes(actual);
    throw new Error(`unsupported operator ${op}`);
  }));
}
/** Allowed iff no Deny matches in either policy and an Allow matches in one (same account). */
function allowed(identity: Statement[], bucket: Statement[], action: string, resource: string, ctx: Record<string, string>) {
  const all = [...identity.map((s) => ({ ...s, Principal: undefined })), ...bucket];
  const hit = all.filter((s) => matches(s, action, resource, ctx));
  return !hit.some((s) => s.Effect === "Deny") && hit.some((s) => s.Effect === "Allow");
}
const tls = { "aws:SecureTransport": "true", "s3:TlsVersion": "1.3" };
const sse = { "s3:x-amz-server-side-encryption": "aws:kms", "s3:x-amz-server-side-encryption-aws-kms-key-id": keyArn };
const consumerBucket = uploadAdmissionBucketStatements({ bucketArn, consumerRoleArn, promotionObjects: srvWriterObjects(bucketArn) }) as Statement[];
const bucketOn = [...transcriptBucketPolicy({ bucketArn, keyArn, eraserArn, accountId, bufferedGcRoleArn: gcRoleArn, uploadInbox: roles }), ...consumerBucket] as Statement[];
const bucketOnAnalysis = [...transcriptBucketPolicy({ bucketArn, keyArn, eraserArn, accountId, bufferedGcRoleArn: gcRoleArn, analysisDeleterArn: pipelineRoleArn, uploadInbox: roles }), ...consumerBucket] as Statement[];

describe("HISTORY_UPLOAD_DIRECT_INFRA", () => {
  it("is off unless exactly 'on', and refuses anything else", () => {
    expect(parseHistoryUploadDirectInfra(undefined)).toBe(false);
    expect(parseHistoryUploadDirectInfra("")).toBe(false);
    expect(parseHistoryUploadDirectInfra("off")).toBe(false);
    expect(parseHistoryUploadDirectInfra("on")).toBe(true);
    for (const bad of ["1", "true", "ON", " on", "yes"]) expect(() => parseHistoryUploadDirectInfra(bad)).toThrow(/HISTORY_UPLOAD_DIRECT_INFRA/);
  });

  it("the run file passes the input only when the flag is on", () => {
    const run = readFileSync(fileURLToPath(new URL("../alchemy.aws.run.ts", import.meta.url)), "utf8");
    expect(run).toContain("...(parseHistoryUploadDirectInfra(process.env.HISTORY_UPLOAD_DIRECT_INFRA) ? { historyUploadDirectInfra: true } : {})");
  });
});

describe("transcriptStore.uploadInboxSse input (hosted HISTORY_UPLOAD_INBOX_SSE)", () => {
  const prod = (extra: Record<string, unknown>) => ({ accountId: TRANSCRIPT_ACCOUNT_ID, region: TRANSCRIPT_REGION, partition: "aws",
    transcriptStore: { bufferedGcRoleArn: `arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:role/synthetic-buffered-gc`, ...extra } as never });
  it("is a known setting that accepts exactly aws:kms (or absent) and refuses anything else", () => {
    expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, prod({}))).not.toThrow();
    expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, prod({ uploadInboxSse: "aws:kms" }))).not.toThrow();
    for (const bad of ["none", "", "AES256", "aws:kms ", null, true, 7])
      expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, prod({ uploadInboxSse: bad }))).toThrow(/uploadInboxSse must be exactly "aws:kms" on hosted.*Nothing was created\./);
  });

  it("the consumer environment is HISTORY_UPLOAD_INBOX_SSE=aws:kms, which the consumer parses as aws:kms", () => {
    expect(UPLOAD_INBOX_SSE_ENV).toBe(UPLOAD_INBOX_SSE_VAR);
    const env = uploadAdmissionEnvironment("aws:kms");
    expect(env).toEqual({ HISTORY_UPLOAD_INBOX_SSE: "aws:kms" });
    expect(uploadDirectConfig({ HISTORY_UPLOAD_DIRECT: "on", ...env }).inboxSse).toBe("aws:kms");
    for (const bad of ["none", "", undefined]) expect(() => uploadAdmissionEnvironment(bad as never)).toThrow(/must be "aws:kms" on hosted/);
  });

  it("self-host keeps its none default (the hosted requirement does not reach selfhost config)", () => {
    for (const v of [undefined, "", "none"]) expect(uploadDirectConfig({ HISTORY_UPLOAD_DIRECT: "on", HISTORY_UPLOAD_INBOX_SSE: v }).inboxSse).toBe("none");
  });
});

describe("transcriptStore.uploadControlRoleArn input", () => {
  const prod = (extra: Record<string, unknown>) => ({ accountId: TRANSCRIPT_ACCOUNT_ID, region: TRANSCRIPT_REGION, partition: "aws",
    transcriptStore: { bufferedGcRoleArn: `arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:role/synthetic-buffered-gc`, ...extra } as never });
  it("accepts a named role in any account and refuses anything else", () => {
    expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, prod({ uploadControlRoleArn: controlRoleArn }))).not.toThrow();
    for (const bad of ["*", "arn:aws:iam::222222222222:root", "arn:aws:iam::222222222222:user/x", "arn:aws-cn:iam::222222222222:role/x", "arn:aws:iam::2222:role/x", 7])
      expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, prod({ uploadControlRoleArn: bad }))).toThrow(/uploadControlRoleArn/);
  });
});

describe("flag off renders the stack byte-identical", () => {
  const modulePath = fileURLToPath(new URL("../transcript-store.ts", import.meta.url));
  // Mock every provider the stage can request, render each scenario with the flag absent, explicitly
  // false, and absent with a control-role input present, and compare the full serialized output
  // (every declared resource's props, in declaration order, plus the stage's return value).
  // Keep the complete render matrix out of the child stdout pipe.
  function readRenderMatrix(script: string): Record<string, unknown> {
    const dir = mkdtempSync(join(tmpdir(), "upload-inbox-render-"));
    const output = join(dir, "renders.json");
    try {
      const child = spawnSync(process.execPath, ["--eval", script], {
        encoding: "utf8", env: { PATH: process.env.PATH, RENDER_OUTPUT: output }, timeout: 120_000,
      });
      if (child.error) throw child.error;
      if (child.status !== 0) throw new Error(child.stderr || `render child exited with ${child.signal ?? child.status}`);
      return JSON.parse(readFileSync(output, "utf8"));
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }
  const script = `import { writeFileSync } from 'node:fs'; import { mock } from 'bun:test'; import * as E from 'effect/Effect';
    const acct='${accountId}', region='${region}'; const seen=[];
    const out=(name,p)=>({userName:p.userName,userArn:'arn:aws:iam::'+acct+':user/96bulls/'+p.userName,roleName:p.roleName,roleArn:'arn:aws:iam::'+acct+':role'+(p.path??'/')+(p.roleName??(p.functionName?name+'-role':name)),keyArn:'arn:aws:kms:'+region+':'+acct+':key/synthetic-'+name,keyId:'synthetic-'+name,bucketName:p.bucketName,trailName:p.trailName,functionName:p.functionName??name,functionArn:'arn:aws:lambda:'+region+':'+acct+':function:'+(p.functionName??name),queueArn:'arn:aws:sqs:'+region+':'+acct+':'+(p.queueName??name),ruleArn:'arn:aws:events:'+region+':'+acct+':rule/'+name,secretArn:'arn:aws:secretsmanager:'+region+':'+acct+':secret:'+name,uuid:'uuid-'+name,functionUrl:'https://synthetic.invalid/'});
    const f=(type)=>(name,props)=>{seen.push({type,name,props});return E.succeed(out(name,props??{}))};
    const ns=(...t)=>Object.fromEntries(t.map(x=>[x,f(x)]));
    mock.module('@alchemy.run/aws',()=>({IAM:ns('User','Role','Policy'),KMS:ns('Key','Alias'),S3:ns('Bucket'),CloudTrail:ns('Trail'),Budgets:ns('Budget'),Lambda:ns('Function','EventSourceMapping','Permission','Url','FunctionUrl'),SQS:ns('Queue'),SecretsManager:ns('Secret'),EventBridge:ns('Rule'),CloudWatch:ns('Alarm'),Logs:ns('LogGroup')}));
    const {transcriptStoreStage}=await import(${JSON.stringify(modulePath)});
    const gc='arn:aws:iam::'+acct+':role/synthetic-buffered-gc';
    const ua={direct:'allowlist',allowlist:['ws:w1','org:org-a']};
    const base={stage:'${stage}',accountId:acct,region,budgetUsd:1,budgetEmail:'test@example.invalid',tags:(c)=>({component:c})};
    const scenarios={
      store:{bufferedGcRoleArn:gc},
      full:{bufferedGcRoleArn:gc,inboxAuthorityKeyRoot:'96bulls/authority-root',sessionPipeline:{searchIndex:true,analysisJobs:{enabled:true}},sessionReadApi:{completeSince:'epoch',analysisBucket:true}},
      noAnalysis:{bufferedGcRoleArn:gc,sessionPipeline:{searchIndex:true},sessionReadApi:{completeSince:'epoch'}},
    };
    const rep=(k,v)=>typeof v==='function'?'[fn]':v;
    const render=async(cfg)=>{seen.length=0;const ret=await E.runPromise(transcriptStoreStage(cfg));return JSON.stringify({resources:seen,ret},rep);};
    const res={};
    for(const [k,store] of Object.entries(scenarios)){
      res[k]={
        absent:await render({...base,transcriptStore:store}),
        explicitFalse:await render({...base,historyUploadDirectInfra:false,transcriptStore:store}),
        controlOnly:await render({...base,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}'}}),
        sseOnly:await render({...base,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms'}}),
        admissionOnly:await render({...base,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua}}),
      };
      res[k].issuerOnly=await render({...base,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua,uploadPresignIssuer:true}});
      res[k].lifecycleOnly=await render({...base,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua,uploadInboxLifecycle:true}});
      if(store.sessionPipeline) res[k].onLifecycle=await render({...base,historyUploadDirectInfra:true,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua,uploadInboxLifecycle:true}});
      if(store.sessionPipeline) res[k].on=await render({...base,historyUploadDirectInfra:true,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua}});
      if(store.sessionPipeline) res[k].onOrgFence=await render({...base,historyUploadDirectInfra:true,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua,uploadOrgFenceAuthority:true}});
      if(store.sessionPipeline) res[k].onIssuer=await render({...base,historyUploadDirectInfra:true,transcriptStore:{...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua,uploadPresignIssuer:true}});
      if(store.sessionPipeline) res[k].onIssuerOnly=await render({...base,historyUploadDirectInfra:true,transcriptStore:{...store,uploadInboxSse:'aws:kms',uploadAdmission:ua,uploadPresignIssuer:true}});
    }
    res.orgFenceInvalid=[];
    const validStore={...scenarios.noAnalysis,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua,uploadOrgFenceAuthority:true};
    for(const cfg of [
      {...base,transcriptStore:validStore},
      {...base,historyUploadDirectInfra:true,transcriptStore:{...validStore,uploadOrgFenceAuthority:false}},
      {...base,historyUploadDirectInfra:true,transcriptStore:{...validStore,uploadControlRoleArn:undefined,uploadPresignIssuer:true}},
      {...base,historyUploadDirectInfra:true,transcriptStore:{...validStore,uploadControlRoleArn:'${controlRoleArn}/'}},
    ]){
      try{await render(cfg);res.orgFenceInvalid.push({refused:false})}catch{res.orgFenceInvalid.push({refused:true,declared:seen.length})}
    }
    res.maxConcurrency20=await render({...base,transcriptStore:{bufferedGcRoleArn:gc,sessionPipeline:{searchIndex:true,maxConcurrency:20}}});
    writeFileSync(process.env.RENDER_OUTPUT, JSON.stringify(res));`;
  const parsed = readRenderMatrix(script);
  const orgFenceInvalid = parsed.orgFenceInvalid as Array<{ refused: boolean; declared?: number }>;
  delete parsed.orgFenceInvalid;
  const maxConcurrency20 = parsed.maxConcurrency20 as string;
  delete parsed.maxConcurrency20;
  const renders = parsed as Record<string, { absent: string; explicitFalse: string; controlOnly: string; sseOnly: string; admissionOnly: string; issuerOnly: string; lifecycleOnly: string; on?: string; onOrgFence?: string; onLifecycle?: string; onIssuer?: string; onIssuerOnly?: string }>;
  const uploadSids = ["DenyUploadInbox", "UploadInboxOnlyItsRoles", "UploadInboxOnlyEraserOrConsumerDeletes", "DesktopUploadEncryptsInboxViaS3", "UploadAdmissionEncryptsAndReadsViaS3",
    "UploadAdmissionReadsTombstonesDeletesUploads", "UploadAdmissionPromotes", "UploadAdmissionListsForMissingKeys", "UploadAdmissionNoHistoryNoAdmin", "UploadAdmissionReads",
    ...CONTROL_JOURNAL_BUCKET_SIDS, ...CONTROL_JOURNAL_KEY_SIDS];

  for (const scenario of ["store", "full", "noAnalysis"]) {
    it(`${scenario}: off, explicit false and inert control-role / uploadInboxSse / uploadAdmission inputs are identical`, () => {
      const r = renders[scenario]!;
      expect(r.explicitFalse).toBe(r.absent);
      expect(r.controlOnly).toBe(r.absent);
      expect(r.sseOnly).toBe(r.absent);
      expect(r.admissionOnly).toBe(r.absent);
      expect(r.issuerOnly).toBe(r.absent);
      expect(r.lifecycleOnly).toBe(r.absent);
    });
    it(`${scenario}: off declares no upload resource, Sid, queue rule or output`, () => {
      const off = renders[scenario]!.absent;
      for (const token of [...UPLOAD_INBOX_RESOURCES, ...uploadSids, UPLOAD_INBOX_NOTIFICATION_ID, ".upload-inbox", "uploadInbox", "desktop-upload", "upload-admission"])
        expect(off).not.toContain(token);
    });
  }

  it("off: the session-pipeline notification carries only the manifests rule", () => {
    const off = JSON.parse(renders.full!.absent);
    expect(off.ret.sessionPipeline.notification.QueueConfigurations.map((q: any) => q.Id)).toEqual(["96bulls-session-pipeline-manifests"]);
  });

  it("session-events-mapping: MaximumConcurrency is 4 when maxConcurrency is omitted and carries an input of 20", () => {
    const mapping = (render: string) => JSON.parse(render).resources.filter((r: any) => r.type === "EventSourceMapping" && r.name === "session-events-mapping");
    for (const omitted of [renders.full!.absent, renders.noAnalysis!.absent]) {
      expect(mapping(omitted)).toHaveLength(1);
      expect(mapping(omitted)[0].props.scalingConfig).toEqual({ MaximumConcurrency: 4 });
    }
    expect(mapping(maxConcurrency20)).toHaveLength(1);
    expect(mapping(maxConcurrency20)[0].props.scalingConfig).toEqual({ MaximumConcurrency: 20 });
  });

  it("on: declares exactly the upload resources, and the notification owns both Ids", () => {
    for (const scenario of ["full", "noAnalysis"]) {
      const on = JSON.parse(renders[scenario]!.on!);
      const off = JSON.parse(renders[scenario]!.absent);
      const added = on.resources.map((r: any) => r.name).filter((n: string) => !off.resources.some((o: any) => o.name === n));
      expect(added.sort()).toEqual([...UPLOAD_INBOX_RESOURCES].sort());
      expect(on.ret.sessionPipeline.notification.QueueConfigurations.map((q: any) => q.Id)).toEqual(["96bulls-session-pipeline-manifests", UPLOAD_INBOX_NOTIFICATION_ID]);
      expect(on.ret.sessionPipeline.notification).toEqual(bucketNotificationConfiguration(sessionPipelineNames(stage, accountId, region).queueArn, u.queueArn));
      const fnRoleArn = `arn:aws:iam::${accountId}:role/upload-admission-role`;
      expect(on.ret.uploadInbox).toEqual({ queueUrl: u.queueUrl, queueArn: u.queueArn, dlqArn: u.dlqArn, uploadRoleArn: u.uploadRoleArn, consumerRoleArn: fnRoleArn,
        functionName: u.function, secretName: u.secret, mappingUuid: "uuid-upload-admission-mapping", consumerEnvironment: { HISTORY_UPLOAD_INBOX_SSE: "aws:kms" } });
      const byName = (n: string) => on.resources.find((r: any) => r.name === n).props;
      // Principals before the key: the upload role and the consumer function (its role) precede transcripts-key.
      const order = on.resources.map((r: any) => r.name);
      expect(order.indexOf("desktop-upload-role")).toBeLessThan(order.indexOf("transcripts-key"));
      expect(order.indexOf("upload-admission")).toBeLessThan(order.indexOf("transcripts-key"));
      // Decision 0004: reserved concurrency 4, batch size 1, partial-batch failures, timeout x6 visibility.
      const fn = byName("upload-admission");
      expect(fn).toMatchObject({ functionName: u.function, main: "src/session-ingest/upload-admission-lambda.ts", handler: "handler", reservedConcurrentExecutions: UPLOAD_ADMISSION_RESERVED_CONCURRENCY, functionUrl: false, timeout: `${UPLOAD_ADMISSION_FUNCTION_TIMEOUT_SECONDS} seconds` });
      expect(UPLOAD_ADMISSION_RESERVED_CONCURRENCY).toBe(4);
      expect(fn.env).toEqual({
        DEPLOYMENT: stage, HISTORY_UPLOAD_DIRECT: "allowlist", HISTORY_UPLOAD_DIRECT_ALLOWLIST: "ws:w1,org:org-a", HISTORY_UPLOAD_INBOX_SSE: "aws:kms",
        UPLOAD_ADMISSION_BUCKET: bucketName, UPLOAD_ADMISSION_SECRET_ID: u.secret,
        // Decision 0005: the consumer admits itself with the S3 ledger, and refuses to start with anything else.
        INGEST_KEY_ROOT: "96bulls", INGEST_LEDGER: "s3", NODE_OPTIONS: "--enable-source-maps",
        // The read-deadline marker the plan contract reads back before the inbox lifecycle (consumer first).
        UPLOAD_INBOX_MAX_OBJECT_AGE_DAYS: "14",
      });
      // No secret value anywhere in the rendered stack: only the container's name.
      expect(JSON.stringify(on)).not.toMatch(/upload_witness_key|cloudflare_queue_token|UPLOAD_WITNESS_KEY/);
      expect(byName("upload-admission-mapping")).toMatchObject({ functionName: u.function, eventSourceArn: u.queueArn, batchSize: 1, functionResponseTypes: ["ReportBatchItemFailures"], enabled: true });
      expect(byName("upload-admission-secret").resourcePolicy).toEqual(uploadAdmissionSecretPolicy({ roleArn: fnRoleArn }));
      expect(byName("upload-admission-events").policy.Statement.find((s: any) => s.Sid === "UploadAdmissionConsumes").Principal).toEqual({ AWS: fnRoleArn });
      expect(byName("transcripts").policy.filter((s: any) => s.Sid?.startsWith("UploadAdmission")).map((s: any) => s.Sid))
        .toEqual(["UploadAdmissionReadsTombstonesDeletesUploads", "UploadAdmissionPromotes", "UploadAdmissionReadsFenceAuthority", "UploadAdmissionListsForMissingKeys", "UploadAdmissionNoHistoryNoAdmin"]);
      expect(byName("transcripts-key").policy.Statement.map((s: any) => s.Sid)).toContain("DesktopUploadEncryptsInboxViaS3");
      expect(byName("transcripts").policy.map((s: any) => s.Sid)).toContain("UploadInboxOnlyItsRoles");
      for (const user of ["transcript-writer", "transcript-reader", "transcript-srv-writer"])
        expect(byName(user).inlinePolicies.transcripts.Statement.at(-1).Sid).toBe("DenyUploadInbox");
      expect(byName("transcript-eraser").inlinePolicies.transcripts.Statement.map((s: any) => s.Sid)).not.toContain("DenyUploadInbox");
      const queue = byName("upload-admission-events");
      expect(queue.visibilityTimeout).toBe(`${6 * UPLOAD_ADMISSION_FUNCTION_TIMEOUT_SECONDS} seconds`);
      expect(queue.redrivePolicy.maxReceiveCount).toBeGreaterThan(0);
      expect(queue.redrivePolicy.deadLetterTargetArn).toBe(u.dlqArn);
      expect(byName("upload-admission-dlq").messageRetentionPeriod).toBe("14 days");
      // Consumer first: the inbox on alone leaves the lifecycle as off; uploadInboxLifecycle then adds the inbox rule,
      // last, and changes nothing else.
      const lifecycleOf = (render: string) => JSON.parse(render).resources.find((r: any) => r.name === "transcripts").props.lifecycleRules;
      expect(byName("transcripts").lifecycleRules).toEqual(transcriptLifecycleRules());
      expect(lifecycleOf(renders[scenario]!.absent)).toEqual(transcriptLifecycleRules());
      const withLifecycle = JSON.parse(renders[scenario]!.onLifecycle!);
      expect(lifecycleOf(renders[scenario]!.onLifecycle!)).toEqual(transcriptLifecycleRules({ uploadInbox: true }));
      expect(lifecycleOf(renders[scenario]!.onLifecycle!).at(-1)).toMatchObject({ ID: "expire-upload-inbox", Filter: { Prefix: "96bulls/.upload-inbox/" }, Expiration: { Days: 15 } });
      const strip = (r: any) => JSON.stringify(r.resources.map((x: any) => (x.name === "transcripts" ? { ...x, props: { ...x.props, lifecycleRules: null } } : x)));
      expect(strip(withLifecycle)).toBe(strip(on));
      const dlqAlarm = byName("upload-admission-dlq-alarm");
      expect(dlqAlarm.Dimensions).toEqual([{ Name: "QueueName", Value: u.dlq }]);
      expect(dlqAlarm.MetricName).toBe("ApproximateNumberOfMessagesVisible");
      expect(byName("desktop-upload-role").assumeRolePolicyDocument).toEqual(desktopUploadTrustPolicy({ controlRoleArn }));
    }
  });

  it("on (STS): the bucket and key name relay-control's role for the privacy-journal read only, exactly as built", () => {
    for (const scenario of ["full", "noAnalysis"]) {
      for (const render of [renders[scenario]!.on!, renders[scenario]!.onIssuer!]) {
        const on = JSON.parse(render);
        const byName = (n: string) => on.resources.find((r: any) => r.name === n).props;
        const bucket = byName("transcripts").policy, key = byName("transcripts-key").policy.Statement;
        const names = (r: any) => r.Principal?.AWS === controlRoleArn || JSON.stringify(r.Condition ?? {}).includes(controlRoleArn);
        expect(bucket.filter(names), scenario).toEqual(controlJournalBucketStatements({ bucketArn, controlRoleArn }));
        expect(key.filter(names), scenario).toEqual([controlJournalKeyStatement({ region, bucketName, controlRoleArn })]);
        // Placed with the other STS-mode statements: after the inbox wall's delete rule, after the desktop-upload key grant.
        const bucketSids = bucket.map((st: any) => st.Sid), keySids = key.map((st: any) => st.Sid);
        expect(bucketSids.slice(bucketSids.indexOf("UploadInboxOnlyEraserOrConsumerDeletes") + 1, bucketSids.indexOf("UploadInboxOnlyEraserOrConsumerDeletes") + 3)).toEqual([...CONTROL_JOURNAL_BUCKET_SIDS]);
        expect(keySids[keySids.indexOf("DesktopUploadEncryptsInboxViaS3") + 1]).toBe(CONTROL_JOURNAL_KEY_SIDS[0]);
        // Not admitted to the inbox: the wall still names only the upload role for Control's chain.
        expect(bucket.find((st: any) => st.Sid === "UploadInboxOnlyItsRoles").Condition.ArnNotEquals["aws:PrincipalArn"]).not.toContain(controlRoleArn);
      }
    }
  });

  it("org authority malformed or incomplete direct calls refuse before declaring any resources", () => {
    expect(orgFenceInvalid).toEqual(Array.from({ length: 4 }, () => ({ refused: true, declared: 0 })));
  });

  it("org authority opt-in changes only the reviewed bucket/key statements; runtime and inbox walls are identical", () => {
    for (const scenario of ["full", "noAnalysis"]) {
      const off = JSON.parse(renders[scenario]!.on!), on = JSON.parse(renders[scenario]!.onOrgFence!);
      const byName = (n: string) => on.resources.find((r: any) => r.name === n).props;
      const bucket = byName("transcripts").policy, key = byName("transcripts-key").policy.Statement;
      expect(bucket.filter((s: any) => CONTROL_FENCE_BUCKET_SIDS.includes(s.Sid))).toEqual(controlFenceBucketStatements({
        bucketArn, keyArn: `arn:aws:kms:${region}:${accountId}:key/synthetic-transcripts-key`, roleArn: controlRoleArn,
      }));
      expect(key.filter((s: any) => CONTROL_FENCE_KEY_SIDS.includes(s.Sid))).toEqual(controlFenceKeyStatements({ region, bucketName, roleArn: controlRoleArn }));
      const copy = structuredClone(on);
      for (const resource of copy.resources) {
        if (resource.name === "transcripts") resource.props.policy = resource.props.policy.filter((s: any) => !CONTROL_FENCE_BUCKET_SIDS.includes(s.Sid));
        if (resource.name === "transcripts-key") resource.props.policy.Statement = resource.props.policy.Statement.filter((s: any) => !CONTROL_FENCE_KEY_SIDS.includes(s.Sid));
      }
      expect(copy).toEqual(off);
    }
  });

  it("controlJournal statements: journals only, an unconditioned list, decrypt from the role's own account", () => {
    const [get, list] = controlJournalBucketStatements({ bucketArn, controlRoleArn });
    expect(get).toEqual({ Sid: "ControlReadsPrivacyJournals", Effect: "Allow", Principal: { AWS: controlRoleArn }, Action: ["s3:GetObject"], Resource: [`${bucketArn}/${PRIVACY_JOURNAL_GLOB}`],
      Condition: { StringEquals: { "s3:authType": "REST-HEADER" } } });
    expect(PRIVACY_JOURNAL_GLOB).toBe("96bulls/.admission-inbox/*/v1/ws=*/m=srv_*/privacy-journal.json");
    // A missing journal must answer 404 (seq 0), not 403: the List carries no condition.
    expect(list).toEqual({ Sid: "ControlListsForMissingJournals", Effect: "Allow", Principal: { AWS: controlRoleArn }, Action: ["s3:ListBucket"], Resource: [bucketArn] });
    const key = controlJournalKeyStatement({ region, bucketName, controlRoleArn });
    expect(key).toEqual({
      Sid: "ControlReadsPrivacyJournalsViaS3", Effect: "Allow", Principal: { AWS: controlRoleArn }, Action: ["kms:Decrypt"], Resource: "*",
      Condition: {
        StringEquals: { "kms:ViaService": `s3.${region}.amazonaws.com`, "kms:CallerAccount": "222222222222" },
        StringLike: { "kms:EncryptionContext:aws:s3:arn": `${bucketArn}/${PRIVACY_JOURNAL_GLOB}` },
      },
    });
    // The bucket's account is not the caller's: the role's own account is.
    expect(key.Condition.StringEquals["kms:CallerAccount"]).not.toBe(accountId);
    for (const bad of ["*", "", "arn:aws:iam::222222222222:user/control", "arn:aws-cn:iam::222222222222:role/control", "arn:aws:iam::22222:role/control"]) {
      expect(() => controlJournalBucketStatements({ bucketArn, controlRoleArn: bad })).toThrow(/uploadControlRoleArn must be a named IAM role/);
      expect(() => controlJournalKeyStatement({ region, bucketName, controlRoleArn: bad })).toThrow(/uploadControlRoleArn must be a named IAM role/);
    }
  });

  it("on + uploadPresignIssuer: adds only the issuer user, named by the wall and the key policy", () => {
    for (const scenario of ["full", "noAnalysis"]) {
      const on = JSON.parse(renders[scenario]!.on!);
      const withIssuer = JSON.parse(renders[scenario]!.onIssuer!);
      const added = withIssuer.resources.map((r: any) => r.name).filter((n: string) => !on.resources.some((o: any) => o.name === n));
      expect(added).toEqual(["upload-presign-issuer"]);
      const byName = (n: string) => withIssuer.resources.find((r: any) => r.name === n).props;
      const order = withIssuer.resources.map((r: any) => r.name);
      expect(order.indexOf("upload-presign-issuer")).toBeLessThan(order.indexOf("transcripts-key"));
      const issuerArn = `arn:aws:iam::${accountId}:user/96bulls/${presignIssuerUserName(stage)}`;
      expect(byName("upload-presign-issuer")).toMatchObject({ userName: presignIssuerUserName(stage), path: "/96bulls/" });
      expect(JSON.stringify(byName("upload-presign-issuer"))).not.toMatch(/AccessKey|secretAccessKey/i);
      const wall = byName("transcripts").policy.find((s: any) => s.Sid === "UploadInboxOnlyItsRoles");
      expect(wall.Condition.ArnNotEquals["aws:PrincipalArn"]).toContain(issuerArn);
      expect(byName("transcripts-key").policy.Statement.filter((s: any) => s.Principal?.AWS === issuerArn).map((s: any) => s.Sid)).toEqual(["PresignIssuerEncryptsInboxViaS3", "PresignIssuerReadsJournalsViaS3"]);
      expect(withIssuer.ret.uploadInbox.presignIssuerUser).toBe(presignIssuerUserName(stage));
      // Everything but the issuer user, the wall and the key policy renders as without it.
      const strip = (r: any) => JSON.stringify(r.resources.filter((x: any) => !["upload-presign-issuer", "transcripts", "transcripts-key"].includes(x.name)));
      expect(strip(withIssuer)).toBe(strip(on));
    }
  });

  it("on + uploadPresignIssuer, no uploadControlRoleArn (hosted presigned uploads): no desktop-upload role, and nothing names one", () => {
    for (const scenario of ["full", "noAnalysis"]) {
      const withRole = JSON.parse(renders[scenario]!.onIssuer!);
      const issuerOnly = JSON.parse(renders[scenario]!.onIssuerOnly!);
      const names = (r: any) => r.resources.map((x: any) => x.name);
      expect(names(issuerOnly)).not.toContain("desktop-upload-role");
      expect(names(withRole).filter((n: string) => n !== "desktop-upload-role")).toEqual(names(issuerOnly));
      const byName = (n: string) => issuerOnly.resources.find((r: any) => r.name === n).props;
      const issuerArn = `arn:aws:iam::${accountId}:user/96bulls/${presignIssuerUserName(stage)}`;
      const fnRoleArn = `arn:aws:iam::${accountId}:role/upload-admission-role`;
      // The wall admits the consumer, the eraser and the issuer only; the key policy has no desktop-upload grant.
      const wall = byName("transcripts").policy.find((st: any) => st.Sid === "UploadInboxOnlyItsRoles");
      const admitted = wall.Condition.ArnNotEquals["aws:PrincipalArn"];
      expect(admitted).toHaveLength(3);
      expect(admitted).toContain(fnRoleArn);
      expect(admitted).toContain(issuerArn);
      expect(admitted).not.toContain(u.uploadRoleArn);
      expect(byName("transcripts-key").policy.Statement.map((st: any) => st.Sid)).not.toContain("DesktopUploadEncryptsInboxViaS3");
      // No relay-control journal read either: Cloud's issuer reads with its own grant.
      for (const sid of [...CONTROL_JOURNAL_BUCKET_SIDS, ...CONTROL_JOURNAL_KEY_SIDS]) expect(JSON.stringify(issuerOnly)).not.toContain(sid);
      expect(byName("transcripts-key").policy.Statement.filter((st: any) => st.Principal?.AWS === issuerArn).map((st: any) => st.Sid)).toEqual(["PresignIssuerEncryptsInboxViaS3", "PresignIssuerReadsJournalsViaS3"]);
      expect(JSON.stringify(issuerOnly)).not.toContain(u.uploadRole);
      expect(issuerOnly.ret.uploadInbox.uploadRoleArn).toBeUndefined();
      expect(issuerOnly.ret.uploadInbox.presignIssuerUser).toBe(presignIssuerUserName(stage));
    }
  });

  describe("transcriptStore.rearmSweeperRoleArn", () => {
    // Synthetic role in another synthetic account; the stage's bucket ARN is read back from the render.
    const rearmRole = "arn:aws:iam::444455556666:role/synthetic-rearm-sweeper";
    const bridgeArn = `arn:aws:iam::${accountId}:user/96bulls-${stage}-inbox-bridge`;
    const rearmScript = script.replace(/const res=\{\};[\s\S]*$/, `const rearm=${JSON.stringify(rearmRole)}, bridge=${JSON.stringify(bridgeArn)}; const res={};
      for(const [k,store] of Object.entries(scenarios)){
        res[k]={off:await render({...base,transcriptStore:store}),undef:await render({...base,transcriptStore:{...store,rearmSweeperRoleArn:undefined}}),on:await render({...base,transcriptStore:{...store,rearmSweeperRoleArn:rearm}})};
        if(store.sessionPipeline){
          const up={...store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua,uploadPresignIssuer:true};
          res[k].inboxOff=await render({...base,historyUploadDirectInfra:true,transcriptStore:up});
          res[k].inboxOn=await render({...base,historyUploadDirectInfra:true,transcriptStore:{...up,rearmSweeperRoleArn:rearm}});
          res[k].bridgeOff=await render({...base,historyUploadDirectInfra:true,transcriptStore:{...up,inboxBridgeUserArn:bridge}});
          res[k].bridgeOn=await render({...base,historyUploadDirectInfra:true,transcriptStore:{...up,inboxBridgeUserArn:bridge,rearmSweeperRoleArn:rearm}});
        }
      }
      writeFileSync(process.env.RENDER_OUTPUT, JSON.stringify(res));`);
    type Pair = { off: string; on: string };
    const rr = readRenderMatrix(rearmScript) as Record<string, Pair & { undef: string; inboxOff?: string; inboxOn?: string; bridgeOff?: string; bridgeOn?: string }>;
    const pairs = Object.entries(rr).flatMap(([k, v]) => [
      [k, { off: v.off, on: v.on }],
      ...(v.inboxOff ? [[`${k} inbox`, { off: v.inboxOff, on: v.inboxOn! }], [`${k} inbox+bridge`, { off: v.bridgeOff!, on: v.bridgeOn! }]] : []),
    ] as [string, Pair][]);
    const props = (render: any, name: string) => render.resources.find((x: any) => x.name === name).props;
    const isRearm = (st: any) => typeof st.Sid === "string" && st.Sid.startsWith("RearmSweeper");
    const expected = (b: string) => {
      const P = { AWS: rearmRole }, a = `arn:aws:s3:::${b}`, t = `${a}/96bulls`;
      return {
        bucket: [
          { Sid: "RearmSweeperLists", Effect: "Allow", Principal: P, Action: ["s3:ListBucket", "s3:ListBucketVersions"], Resource: a },
          { Sid: "RearmSweeperReads", Effect: "Allow", Principal: P, Action: "s3:GetObject", Resource: [`${t}/.admission-inbox/*/ledger/rearm/*`, `${t}/.admission-inbox/*/ledger/owners/*`, `${t}/.admission-inbox/*/upload-fences.json`, `${t}/.ledger/rearm-sweeper/*`, `${t}/*/v1/ws=*/manifest.json`] },
          { Sid: "RearmSweeperWritesProgress", Effect: "Allow", Principal: P, Action: "s3:PutObject", Resource: [`${t}/.admission-inbox/*/ledger/rearm/*.done/*`, `${t}/.admission-inbox/*/ledger/rearm/*.corrupt/*`, `${t}/.ledger/rearm-sweeper/*`] },
          { Sid: "RearmSweeperDeletesCanonicalVersions", Effect: "Allow", Principal: P, Action: "s3:DeleteObjectVersion", Resource: [`${t}/*/v1/ws=*`, `${t}/*/live-sessions/v1/ws=*`] },
          { Sid: "RearmSweeperNeverDotPrefixes", Effect: "Deny", Principal: P, Action: ["s3:DeleteObject", "s3:DeleteObjectVersion"], Resource: `${t}/.*` },
        ],
        key: {
          Sid: "RearmSweeperReadsViaS3", Effect: "Allow", Principal: P, Action: ["kms:Decrypt", "kms:GenerateDataKey"], Resource: "*",
          Condition: { StringEquals: { "kms:ViaService": `s3.${region}.amazonaws.com`, "kms:CallerAccount": "444455556666" }, StringLike: { "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${b}/96bulls/*` } },
        },
      };
    };

    it("off (absent or undefined) renders no rearm statement, and is byte-identical to on minus exactly the six statements and the deny's last principal", () => {
      for (const v of Object.values(rr)) expect(v.undef).toBe(v.off);
      for (const [name, { off, on }] of pairs) {
        expect(off, name).not.toContain("RearmSweeper");
        expect(off, name).not.toContain("444455556666");
        const stripped = JSON.parse(on);
        props(stripped, "transcripts").policy = props(stripped, "transcripts").policy.filter((st: any) => !isRearm(st));
        // OnlyTheEraserDeletes gained exactly the sweeper, once, last, after the eraser and the GC.
        const denyOn = props(stripped, "transcripts").policy.find((st: any) => st.Sid === "OnlyTheEraserDeletes");
        const denyOff = props(JSON.parse(off), "transcripts").policy.find((st: any) => st.Sid === "OnlyTheEraserDeletes");
        const list = denyOn.Condition.ArnNotEquals["aws:PrincipalArn"];
        expect(Array.isArray(list), name).toBe(true);
        expect(list, name).toEqual([...[denyOff.Condition.ArnNotEquals["aws:PrincipalArn"]].flat(), rearmRole]);
        expect(list.length, name).toBe(3);
        expect(list.filter((x: string) => x === rearmRole).length, name).toBe(1);
        expect(on.split(rearmRole).length - 1, name).toBe(7);
        const rest = list.slice(0, -1);
        denyOn.Condition.ArnNotEquals["aws:PrincipalArn"] = rest.length === 1 ? rest[0] : rest;
        props(stripped, "transcripts-key").policy.Statement = props(stripped, "transcripts-key").policy.Statement.filter((st: any) => !isRearm(st));
        expect(JSON.stringify(stripped), name).toBe(off);
      }
    });

    it("on: exactly the six statements, the bucket's five last and in order", () => {
      for (const [name, { on }] of pairs) {
        const o = JSON.parse(on);
        const want = expected(props(o, "transcripts").bucketName);
        const bucket = props(o, "transcripts").policy;
        expect(bucket.filter(isRearm), name).toEqual(want.bucket);
        expect(bucket.slice(-5), name).toEqual(want.bucket);
        expect(props(o, "transcripts-key").policy.Statement.filter(isRearm), name).toEqual([want.key]);
        expect(on.match(/RearmSweeper[A-Za-z]*/g)?.length, name).toBe(6);
      }
    });

    it("on: the key statement sits after the presign issuer's and before the inbox bridge's, last without the bridge", () => {
      for (const [name, { on }] of pairs) {
        const sids = props(JSON.parse(on), "transcripts-key").policy.Statement.map((st: any) => st.Sid);
        const at = sids.indexOf("RearmSweeperReadsViaS3");
        if (name.endsWith("inbox+bridge")) {
          expect(sids[at - 1], name).toBe("PresignIssuerReadsJournalsViaS3");
          expect(sids[at + 1], name).toBe("InboxBridgeEncryptsInboxViaS3");
        } else {
          if (name.endsWith("inbox")) expect(sids[at - 1], name).toBe("PresignIssuerReadsJournalsViaS3");
          expect(at, name).toBe(sids.length - 1);
        }
      }
    });

    it("refuses a user, a wildcard or a non-string before declaring anything", () => {
      for (const bad of ["'arn:aws:iam::444455556666:user/synthetic-rearm-sweeper'", "'*'", "''", "7"]) {
        const x = spawnSync(process.execPath, ["--eval", script.replace(/const res=\{\};[\s\S]*$/, `try{await E.runPromise(transcriptStoreStage({...base,transcriptStore:{...scenarios.store,rearmSweeperRoleArn:${bad}}}));console.log(JSON.stringify({ok:true}));}catch(e){console.log(JSON.stringify({ok:false,declared:seen.length,message:String(e?.message??e)}));}`)], { encoding: "utf8", env: { PATH: process.env.PATH }, timeout: 60_000 });
        if (x.status !== 0) throw new Error(x.stderr);
        const out = JSON.parse(x.stdout.trim().split("\n").at(-1)!);
        expect(out, bad).toMatchObject({ ok: false, declared: 0 });
        expect(out.message, bad).toContain("rearmSweeperRoleArn");
      }
    });
  });

  it("on: refuses without a control role or without the session pipeline", () => {
    const refuse = (store: string) => spawnSync(process.execPath, ["--eval", script.replace(/const res=\{\};[\s\S]*$/, `await E.runPromise(transcriptStoreStage({...base,historyUploadDirectInfra:true,transcriptStore:${store}}));`)], { encoding: "utf8", env: { PATH: process.env.PATH }, timeout: 60_000 });
    const noControl = refuse("scenarios.full");
    expect(noControl.status).not.toBe(0);
    expect(noControl.stderr).toContain("uploadControlRoleArn is required");
    expect(noControl.stderr).toContain("unless transcriptStore.uploadPresignIssuer is true");
    // Neither the role ARN nor the presign issuer: still refused (also with the issuer flag absent but the rest set).
    const neither = refuse(`{...scenarios.full,uploadInboxSse:'aws:kms',uploadAdmission:ua}`);
    expect(neither.status).not.toBe(0);
    expect(neither.stderr).toContain("uploadControlRoleArn is required");
    const noPipeline = refuse(`{...scenarios.store,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms',uploadAdmission:ua}`);
    expect(noPipeline.status).not.toBe(0);
    expect(noPipeline.stderr).toContain("sessionPipeline is required");
    const noAdmission = refuse(`{...scenarios.full,uploadControlRoleArn:'${controlRoleArn}',uploadInboxSse:'aws:kms'}`);
    expect(noAdmission.status).not.toBe(0);
    expect(noAdmission.stderr).toContain("transcriptStore.uploadAdmission is required");
  });

  // Hosted HISTORY_UPLOAD_INBOX_SSE: required, exactly aws:kms. Each case reports how many resources were
  // declared before the refusal (must be 0) and the refusal message.
  const attempt = (infra: boolean, sse: string | undefined) => {
    const store = `{...scenarios.full,uploadControlRoleArn:'${controlRoleArn}',uploadAdmission:ua${sse === undefined ? "" : `,uploadInboxSse:${JSON.stringify(sse)}`}}`;
    const r = spawnSync(process.execPath, ["--eval", script.replace(/const res=\{\};[\s\S]*$/, `try{await E.runPromise(transcriptStoreStage({...base,historyUploadDirectInfra:${infra},transcriptStore:${store}}));console.log(JSON.stringify({ok:true,declared:seen.length}));}catch(e){console.log(JSON.stringify({ok:false,declared:seen.length,message:String(e?.message??e)}));}`)], { encoding: "utf8", env: { PATH: process.env.PATH }, timeout: 60_000 });
    if (r.status !== 0) throw new Error(r.stderr);
    return JSON.parse(r.stdout.trim().split("\n").at(-1)!) as { ok: boolean; declared: number; message?: string };
  };

  it("on + uploadInboxSse aws:kms passes", () => {
    const r = attempt(true, "aws:kms");
    expect(r.ok).toBe(true);
    expect(r.declared).toBeGreaterThan(0);
  });

  it("on + uploadInboxSse unset refuses before declaring anything (required, never defaulted)", () => {
    const r = attempt(true, undefined);
    expect(r).toMatchObject({ ok: false, declared: 0 });
    expect(r.message).toContain(`${stage} historyUploadDirectInfra is on: transcriptStore.uploadInboxSse is required and must be exactly "aws:kms"`);
    expect(r.message).toContain("Nothing was created.");
  });

  it("on + none, empty or any other value refuses before declaring anything", () => {
    for (const bad of ["none", "", "AES256", "aws:kms ", "AWS:KMS", "aws:kms:dsse"]) {
      const r = attempt(true, bad);
      expect(r).toMatchObject({ ok: false, declared: 0 });
      expect(r.message).toContain(`transcriptStore.uploadInboxSse must be exactly "aws:kms" on hosted, got ${JSON.stringify(bad)}`);
      expect(r.message).toContain("Nothing was created.");
    }
  });

  it("off: unset is untouched; aws:kms is inert; none/other still refuse (a hosted input never names them)", () => {
    expect(attempt(false, undefined).ok).toBe(true);
    expect(attempt(false, "aws:kms").ok).toBe(true);
    for (const bad of ["none", "", "AES256"]) {
      const r = attempt(false, bad);
      expect(r).toMatchObject({ ok: false, declared: 0 });
      expect(r.message).toContain("transcriptStore.uploadInboxSse must be exactly \"aws:kms\" on hosted");
    }
  });
});

describe("bucket notification", () => {
  it("one rule off, both rules on, the inbox rule exact", () => {
    expect(bucketNotificationConfiguration("arn:q").QueueConfigurations.map((q) => q.Id)).toEqual(["96bulls-session-pipeline-manifests"]);
    const on = bucketNotificationConfiguration("arn:q", "arn:u");
    expect(on.QueueConfigurations[0]).toEqual(bucketNotificationConfiguration("arn:q").QueueConfigurations[0]!);
    expect(on.QueueConfigurations[1]).toEqual({
      Id: "96bulls-upload-inbox",
      QueueArn: "arn:u",
      Events: ["s3:ObjectCreated:*"],
      Filter: { Key: { FilterRules: [{ Name: "prefix", Value: "96bulls/.upload-inbox/" }, { Name: "suffix", Value: ".json.zst" }] } },
    });
  });
});

describe("desktop-upload role", () => {
  const policy = desktopUploadPolicy({ bucketArn, accountId, region, keyAlias }).Statement as Statement[];
  const ctx = { ...tls, ...sse, "aws:PrincipalArn": u.uploadRoleArn, "s3:if-none-match": "*" };

  it("trusts only the control role, and only with a source identity", () => {
    const trust = desktopUploadTrustPolicy({ controlRoleArn }).Statement;
    expect(trust).toHaveLength(1);
    expect(trust[0]!.Principal).toEqual({ AWS: controlRoleArn });
    expect([...trust[0]!.Action].sort()).toEqual(["sts:AssumeRole", "sts:SetSourceIdentity", "sts:TagSession"]);
    expect(trust[0]!.Condition).toEqual({ Null: { "sts:SourceIdentity": "false" } });
  });

  it("holds only s3:PutObject (plus encrypt-only key use)", () => {
    const actions = policy.flatMap((s) => many(s.Action));
    expect(actions.filter((a) => a.startsWith("s3:"))).toEqual(["s3:PutObject"]);
    expect(actions.filter((a) => a.startsWith("kms:")).sort()).toEqual(["kms:Encrypt", "kms:GenerateDataKey"]);
    expect(policy.every((s) => s.Effect === "Allow")).toBe(true);
  });

  it("puts create-only, SSE-KMS with this key, under the inbox only", () => {
    expect(allowed(policy, bucketOn, "s3:PutObject", inboxKey, ctx)).toBe(true);
    expect(allowed(policy, bucketOn, "s3:PutObject", sessionKey, ctx)).toBe(false);
    expect(allowed(policy, bucketOn, "s3:PutObject", srvKey, ctx)).toBe(false);
    expect(allowed(policy, bucketOn, "s3:PutObject", inboxKey, { ...ctx, "s3:if-none-match": undefined as never })).toBe(false);
    expect(allowed(policy, bucketOn, "s3:PutObject", inboxKey, { ...ctx, "s3:x-amz-server-side-encryption": "AES256" })).toBe(false);
    expect(allowed(policy, bucketOn, "s3:PutObject", inboxKey, { ...ctx, "s3:x-amz-server-side-encryption-aws-kms-key-id": `arn:aws:kms:${region}:${accountId}:key/other` })).toBe(false);
    for (const action of ["s3:GetObject", "s3:ListBucket", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:GetObjectVersion"])
      expect(allowed(policy, bucketOn, action, inboxKey, ctx)).toBe(false);
  });

  it("the key policy lets it GenerateDataKey/Encrypt for inbox objects only", () => {
    const key = transcriptKeyPolicy({ accountId, region, bucketName, writerArn, srvWriterArn, readerArn, uploadInbox: roles }).Statement as Statement[];
    const mine = key.filter((s) => many(s.Principal?.AWS).includes(u.uploadRoleArn));
    expect(mine.flatMap((s) => many(s.Action)).sort()).toEqual(["kms:Encrypt", "kms:GenerateDataKey"]);
    const kctx = { "aws:PrincipalArn": u.uploadRoleArn, "kms:ViaService": `s3.${region}.amazonaws.com`, "kms:CallerAccount": accountId };
    expect(allowed([], key, "kms:GenerateDataKey", keyArn, { ...kctx, "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${bucketName}/${UPLOAD_INBOX_PREFIX}org-a/x.json.zst` })).toBe(true);
    expect(allowed([], key, "kms:GenerateDataKey", keyArn, { ...kctx, "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${bucketName}/96bulls/org-a/v1/x` })).toBe(false);
    expect(allowed([], key, "kms:Decrypt", keyArn, { ...kctx, "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${bucketName}/${UPLOAD_INBOX_PREFIX}org-a/x.json.zst` })).toBe(false);
  });
});

describe("the inbox wall", () => {
  const ctx = (principal: string) => ({ ...tls, ...sse, "aws:PrincipalArn": principal });
  const users = {
    writer: [writerArn, transcriptWriterPolicy(bucketArn, { denyUploadInbox: true }).Statement],
    reader: [readerArn, transcriptReaderPolicy(bucketArn, { denyUploadInbox: true }).Statement],
    srvWriter: [srvWriterArn, transcriptSrvWriterPolicy({ bucketArn, accountId, region, keyAlias, denyUploadInbox: true }).Statement],
  } as const;

  it("the writer, reader and srv-writer keep their session access but lose the inbox (identity deny alone)", () => {
    for (const [arn, policy] of Object.values(users)) {
      for (const action of ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]) expect(allowed(policy as Statement[], [], action, inboxKey, ctx(arn))).toBe(false);
      expect(policy.at(-1)).toEqual({ Sid: "DenyUploadInbox", Effect: "Deny", Action: ["s3:*"], Resource: [`${bucketArn}/96bulls/.upload-inbox/*`] });
    }
    expect(allowed(users.reader[1] as Statement[], bucketOn, "s3:GetObject", sessionKey, ctx(readerArn))).toBe(true);
    expect(allowed(users.writer[1] as Statement[], bucketOn, "s3:GetObject", sessionKey, ctx(writerArn))).toBe(true);
    expect(allowed(users.srvWriter[1] as Statement[], bucketOn, "s3:PutObject", srvKey, ctx(srvWriterArn))).toBe(true);
  });

  it("without the identity deny, the old wildcards would have reached inbox keys (why the wall exists)", () => {
    expect(allowed(transcriptReaderPolicy(bucketArn).Statement as Statement[], [], "s3:GetObject", inboxKey, ctx(readerArn))).toBe(true);
  });

  it("the bucket policy denies every other principal, including the pipeline, GC and the users", () => {
    const wideAllow = [{ Effect: "Allow", Action: ["s3:*"], Resource: [`${bucketArn}/*`] }];
    for (const p of [pipelineRoleArn, gcRoleArn, writerArn, readerArn, srvWriterArn, `arn:aws:iam::${accountId}:role/admin`])
      for (const action of ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"])
        for (const bucket of [bucketOn, bucketOnAnalysis]) expect(allowed(wideAllow, bucket, action, inboxKey, ctx(p))).toBe(false);
    // Outside the inbox, the bucket policy changes nothing for the pipeline.
    expect(allowed(wideAllow, bucketOn, "s3:GetObject", sessionKey, ctx(pipelineRoleArn))).toBe(true);
  });

  it("only the consumer and the eraser delete inbox objects; elsewhere the eraser-only deny is unchanged", () => {
    const wideAllow = [{ Effect: "Allow", Action: ["s3:*"], Resource: [`${bucketArn}/*`] }];
    for (const bucket of [bucketOn, bucketOnAnalysis]) {
      expect(allowed(wideAllow, bucket, "s3:DeleteObject", inboxKey, ctx(consumerRoleArn))).toBe(true);
      expect(allowed(wideAllow, bucket, "s3:DeleteObject", inboxKey, ctx(eraserArn))).toBe(true);
      expect(allowed(wideAllow, bucket, "s3:DeleteObject", inboxKey, ctx(u.uploadRoleArn))).toBe(false);
      expect(allowed(wideAllow, bucket, "s3:DeleteObject", sessionKey, ctx(consumerRoleArn))).toBe(false);
      expect(allowed(wideAllow, bucket, "s3:DeleteObject", sessionKey, ctx(eraserArn))).toBe(true);
    }
    // Outside the inbox every principal's delete outcome equals the flag-off policy's.
    const offPolicy = transcriptBucketPolicy({ bucketArn, keyArn, eraserArn, accountId, bufferedGcRoleArn: gcRoleArn }) as Statement[];
    const bufferedKey = `${bucketArn}/96bulls/org-a/live-batches/b1/x.ndjson`;
    for (const p of [eraserArn, gcRoleArn, pipelineRoleArn, writerArn, consumerRoleArn, u.uploadRoleArn])
      for (const key of [sessionKey, srvKey, bufferedKey])
        for (const action of ["s3:DeleteObject", "s3:DeleteObjectVersion"])
          expect(allowed(wideAllow, bucketOn, action, key, ctx(p))).toBe(allowed(wideAllow, offPolicy, action, key, ctx(p)));
    // Analysis results stay deletable by the analysis worker with the inbox carve-out added.
    expect(allowed(wideAllow, bucketOnAnalysis, "s3:DeleteObject", `${bucketArn}/96bulls/org-a/analysis-results/v1/x.json`, ctx(pipelineRoleArn)))
      .toBe(allowed(wideAllow, transcriptBucketPolicy({ bucketArn, keyArn, eraserArn, accountId, bufferedGcRoleArn: gcRoleArn, analysisDeleterArn: pipelineRoleArn }) as Statement[], "s3:DeleteObject", `${bucketArn}/96bulls/org-a/analysis-results/v1/x.json`, ctx(pipelineRoleArn)));
  });
});

describe("upload-admission consumer (bucket grants on its function role)", () => {
  const ctx = { ...tls, "aws:PrincipalArn": consumerRoleArn };

  it("reads, tombstones and deletes inbox objects, and promotes through the srv-writer layout (no identity policy needed)", () => {
    for (const action of ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]) expect(allowed([], bucketOn, action, inboxKey, ctx)).toBe(true);
    expect(allowed([], bucketOn, "s3:PutObject", admissionKey, ctx)).toBe(true);
    expect(allowed([], bucketOn, "s3:PutObject", srvKey, ctx)).toBe(true);
    expect(allowed([], bucketOn, "s3:GetObject", sessionKey, ctx)).toBe(false);
    expect(allowed([], bucketOn, "s3:DeleteObject", srvKey, ctx)).toBe(false);
    expect(allowed([], bucketOn, "s3:DeleteObject", admissionKey, ctx)).toBe(false);
    expect(allowed([], bucketOn, "s3:DeleteObjectVersion", inboxKey, ctx)).toBe(false);
    expect(allowed([], bucketOn, "s3:GetObjectVersion", inboxKey, ctx)).toBe(false);
    expect(allowed([], bucketOn, "s3:ListBucket", bucketArn, ctx)).toBe(true);
    // A PUT without SSE headers gets the bucket default key; any other encryption is refused.
    expect(allowed([], bucketOn, "s3:PutObject", srvKey, { ...ctx, "s3:x-amz-server-side-encryption": "AES256" })).toBe(false);
    expect(allowed([], bucketOn, "s3:PutObject", srvKey, { ...ctx, "s3:x-amz-server-side-encryption": "aws:kms", "s3:x-amz-server-side-encryption-aws-kms-key-id": `arn:aws:kms:${region}:${accountId}:key/other` })).toBe(false);
    // Another principal gets nothing from these grants.
    expect(allowed([], bucketOn, "s3:GetObject", admissionKey, { ...ctx, "aws:PrincipalArn": pipelineRoleArn })).toBe(false);
  });

  it("reads exactly the fence-authority marker (GET only), the key ledger-s3.ts reads under INGEST_KEY_ROOT", () => {
    expect(FENCE_AUTHORITY_MARKER_KEY).toBe(fenceAuthorityKey(TENANT_KEY_BASE));
    const marker = `${bucketArn}/${FENCE_AUTHORITY_MARKER_KEY}`;
    expect(allowed([], bucketOn, "s3:GetObject", marker, ctx)).toBe(true);
    for (const action of ["s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"]) expect(allowed([], bucketOn, action, marker, ctx)).toBe(false);
    for (const other of [`${bucketArn}/${TENANT_KEY_BASE}/.ledger/other.json`, `${bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authority.json.bak`])
      expect(allowed([], bucketOn, "s3:GetObject", other, ctx)).toBe(false);
    expect(allowed([], bucketOn, "s3:GetObject", marker, { ...ctx, "aws:PrincipalArn": pipelineRoleArn })).toBe(false);
    const grant = consumerBucket.find((st) => st.Sid === "UploadAdmissionReadsFenceAuthority")!;
    expect(grant).toMatchObject({ Effect: "Allow", Action: ["s3:GetObject"], Resource: [marker, `${bucketArn}/${FENCE_AUTHORITY_ORG_MARKERS}`] });
  });

  it("reads the per-org markers (GET only, that prefix only), the keys ledger-s3.ts reads per org", () => {
    const orgMarker = `${bucketArn}/${orgFenceAuthorityKey(TENANT_KEY_BASE, "org-a")}`;
    expect(orgMarker).toBe(`${bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authority/org-a.json`);
    expect(allowed([], bucketOn, "s3:GetObject", orgMarker, ctx)).toBe(true);
    for (const action of ["s3:PutObject", "s3:DeleteObject", "s3:GetObjectVersion"]) expect(allowed([], bucketOn, action, orgMarker, ctx)).toBe(false);
    for (const other of [`${bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authorityX/org-a.json`, `${bucketArn}/${TENANT_KEY_BASE}/.ledger/org-a.json`, `${bucketArn}/${TENANT_KEY_BASE}/.ledger/fence-authority`])
      expect(allowed([], bucketOn, "s3:GetObject", other, ctx)).toBe(false);
    expect(allowed([], bucketOn, "s3:GetObject", orgMarker, { ...ctx, "aws:PrincipalArn": pipelineRoleArn })).toBe(false);
    // The deployment-wide stop sits under the same prefix: the existing grant covers it, GET only.
    const stop = `${bucketArn}/${fenceAuthorityStopKey(TENANT_KEY_BASE)}`;
    expect(allowed([], bucketOn, "s3:GetObject", stop, ctx)).toBe(true);
    expect(allowed([], bucketOn, "s3:PutObject", stop, ctx)).toBe(false);
  });

  it("the existing promotion grant covers every S3 ledger object (owners, revisions, batches, fence, re-arm): read and write, never delete", () => {
    const k = s3LedgerKeys(TENANT_KEY_BASE, { orgId: "org-a", workspaceId: "w1", userId: "user-1" });
    const ledgerKeys = [k.owner("origin-1", "claude", "s1"), k.revisions("origin-1", "r1"), k.batch("origin-1", "b1"), k.fence, k.rearm("origin-1", "claude", "s1")];
    expect(ledgerKeys[0]).toContain("/ledger/owners/");
    expect(ledgerKeys[1]).toContain("/ledger/revisions/");
    for (const key of ledgerKeys.map((x) => `${bucketArn}/${x}`)) {
      expect(allowed([], bucketOn, "s3:GetObject", key, ctx)).toBe(true);
      expect(allowed([], bucketOn, "s3:PutObject", key, ctx)).toBe(true);
      expect(allowed([], bucketOn, "s3:DeleteObject", key, ctx)).toBe(false);
    }
  });

  it("the consumer's admin deny names only the consumer", () => {
    const deny = consumerBucket.find((s) => s.Sid === "UploadAdmissionNoHistoryNoAdmin")!;
    expect(deny.Condition).toEqual({ ArnEquals: { "aws:PrincipalArn": consumerRoleArn } });
  });

  it("inputs: required when on, validated when off, allowlist only with direct allowlist", () => {
    const refuse = (why: string): never => { throw new Error(why); };
    expect(() => assertUploadAdmissionInputs(undefined, false, refuse)).not.toThrow();
    expect(() => assertUploadAdmissionInputs(undefined, true, refuse)).toThrow(/uploadAdmission is required/);
    for (const direct of ["off", "on"]) expect(() => assertUploadAdmissionInputs({ direct }, true, refuse)).not.toThrow();
    expect(() => assertUploadAdmissionInputs({ direct: "allowlist", allowlist: ["ws:w1"] }, true, refuse)).not.toThrow();
    for (const bad of [
      { direct: "allowlist" }, { direct: "allowlist", allowlist: [] }, { direct: "allowlist", allowlist: ["w1"] },
      { direct: "allowlist", allowlist: ["ws:.x"] }, { direct: "allowlist", allowlist: ["ws:a", "ws:a"] },
      { direct: "on", allowlist: ["ws:w1"] }, { direct: "ON" }, {},
      // Decision 0005 removed the Cloudflare queue hand-off: its old inputs are unknown settings now.
      { direct: "on", cloudflareAccountId: "0123456789abcdef0123456789abcdef" }, { direct: "on", admissionQueueId: "fedcba9876543210fedcba9876543210" },
      { direct: "on", witnessKey: "x" }, null, [],
    ]) expect(() => assertUploadAdmissionInputs(bad, false, refuse)).toThrow(/uploadAdmission/);
  });

  it("the queue takes S3 events from this bucket only, and the consumer cannot send", () => {
    const q = uploadAdmissionQueuePolicy({ queueArn: u.queueArn, bucketArn, accountId, consumerRoleArn }).Statement as Statement[];
    const s3 = q.find((s) => s.Principal?.Service === "s3.amazonaws.com")!;
    expect(s3.Condition).toEqual({ ArnEquals: { "aws:SourceArn": bucketArn }, StringEquals: { "aws:SourceAccount": accountId } });
    expect(many(s3.Action)).toEqual(["sqs:SendMessage"]);
    const consumer = q.find((s) => s.Principal?.AWS === consumerRoleArn)!;
    expect(many(consumer.Action)).not.toContain("sqs:SendMessage");
    expect(UPLOAD_ADMISSION_VISIBILITY_TIMEOUT_SECONDS).toBe(6 * UPLOAD_ADMISSION_FUNCTION_TIMEOUT_SECONDS);
  });

  it("names carry no production identifiers", () => {
    expect(JSON.stringify(u)).not.toContain(TRANSCRIPT_ACCOUNT_ID);
    expect(uploadInboxNames(stage, accountId, region).queue).toBe(`96bulls-${stage}-upload-admission`);
  });
});

describe("hosted presigned issuer user (cloud#6244)", () => {
  const issuerArn = `arn:aws:iam::${accountId}:user/96bulls/${presignIssuerUserName(stage)}`;
  const policy = uploadPresignIssuerPolicy({ bucketArn, accountId, region, keyAlias }).Statement as Statement[];
  const issuerRoles = { ...roles, presignIssuerArn: issuerArn };
  const bucket = [...transcriptBucketPolicy({ bucketArn, keyArn, eraserArn, accountId, bufferedGcRoleArn: gcRoleArn, uploadInbox: issuerRoles }), ...consumerBucket] as Statement[];
  const journal = `${bucketArn}/96bulls/.admission-inbox/org-a/v1/ws=w1/m=srv_0123456789abcdef0123456789abcdef/privacy-journal.json`;
  const put = { ...tls, ...sse, "aws:PrincipalArn": issuerArn, "s3:if-none-match": "*", "s3:authType": "REST-QUERY-STRING", "s3:signatureAge": "60000" };
  const get = { ...tls, "aws:PrincipalArn": issuerArn, "s3:authType": "REST-HEADER" };

  it("presigned, create-only, SSE-KMS PUTs under the inbox only", () => {
    expect(allowed(policy, bucket, "s3:PutObject", inboxKey, put)).toBe(true);
    for (const [k, v] of [["s3:if-none-match", undefined], ["s3:x-amz-server-side-encryption", "AES256"], ["s3:x-amz-server-side-encryption-aws-kms-key-id", `arn:aws:kms:${region}:${accountId}:key/other`],
      ["s3:authType", "REST-HEADER"], ["s3:signatureAge", String(PRESIGN_MAX_SIGNATURE_AGE_MS + 1)]] as const)
      expect(allowed(policy, bucket, "s3:PutObject", inboxKey, { ...put, [k]: v as never })).toBe(false);
    for (const key of [sessionKey, srvKey, admissionKey, journal]) expect(allowed(policy, bucket, "s3:PutObject", key, put)).toBe(false);
  });

  it("reads privacy journals (header-signed) and nothing else; never deletes", () => {
    expect(allowed(policy, bucket, "s3:GetObject", journal, get)).toBe(true);
    expect(allowed(policy, bucket, "s3:GetObject", journal, { ...get, "s3:authType": "REST-QUERY-STRING" })).toBe(false);
    for (const key of [inboxKey, admissionKey, sessionKey, srvKey]) expect(allowed(policy, bucket, "s3:GetObject", key, get)).toBe(false);
    for (const action of ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:GetObjectVersion", "s3:PutObjectAcl"])
      for (const key of [inboxKey, journal]) expect(allowed(policy, bucket, action, key, put)).toBe(false);
  });

  it("lists only for the missing-journal 404, never under a tenant or inbox prefix", () => {
    expect(allowed(policy, bucket, "s3:ListBucket", bucketArn, get)).toBe(true);
    expect(allowed(policy, bucket, "s3:ListBucket", bucketArn, { ...get, "s3:prefix": "96bulls/.admission-inbox/org-a/" })).toBe(true);
    for (const prefix of ["96bulls/org-a/", "96bulls/.upload-inbox/", ""]) expect(allowed(policy, bucket, "s3:ListBucket", bucketArn, { ...get, "s3:prefix": prefix })).toBe(false);
  });

  it("no non-S3/KMS action at all", () => {
    for (const action of ["sts:AssumeRole", "iam:CreateAccessKey", "sqs:SendMessage", "secretsmanager:GetSecretValue"]) expect(allowed(policy, [], action, "*", get)).toBe(false);
  });

  it("the key policy lets it encrypt inbox objects and decrypt journals, via S3 only", () => {
    const key = transcriptKeyPolicy({ accountId, region, bucketName, writerArn, srvWriterArn, readerArn, uploadInbox: issuerRoles }).Statement as Statement[];
    const kctx = { "aws:PrincipalArn": issuerArn, "kms:ViaService": `s3.${region}.amazonaws.com`, "kms:CallerAccount": accountId };
    const ctx = (k: string) => ({ ...kctx, "kms:EncryptionContext:aws:s3:arn": `arn:aws:s3:::${bucketName}/${k}` });
    expect(allowed([], key, "kms:GenerateDataKey", keyArn, ctx(`${UPLOAD_INBOX_PREFIX}org-a/x.json.zst`))).toBe(true);
    expect(allowed([], key, "kms:Decrypt", keyArn, ctx("96bulls/.admission-inbox/org-a/v1/ws=w1/m=srv_ab/privacy-journal.json"))).toBe(true);
    expect(allowed([], key, "kms:Decrypt", keyArn, ctx(`${UPLOAD_INBOX_PREFIX}org-a/x.json.zst`))).toBe(false);
    expect(allowed([], key, "kms:Decrypt", keyArn, ctx("96bulls/org-a/v1/ws=w1/m=srv_ab/x"))).toBe(false);
    expect(allowed([], key, "kms:GenerateDataKey", keyArn, { ...ctx(`${UPLOAD_INBOX_PREFIX}org-a/x.json.zst`), "kms:ViaService": "kms.amazonaws.com" })).toBe(false);
  });

  it("the input is exactly true or absent", () => {
    const prod = (extra: Record<string, unknown>) => ({ accountId: TRANSCRIPT_ACCOUNT_ID, region: TRANSCRIPT_REGION, partition: "aws",
      transcriptStore: { bufferedGcRoleArn: `arn:aws:iam::${TRANSCRIPT_ACCOUNT_ID}:role/synthetic-buffered-gc`, ...extra } as never });
    expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, prod({ uploadPresignIssuer: true }))).not.toThrow();
    for (const bad of [false, "true", 1]) expect(() => assertTranscriptStoreInputs(TRANSCRIPT_STAGE, prod({ uploadPresignIssuer: bad }))).toThrow(/uploadPresignIssuer must be true/);
  });
});

describe("INGEST_LEDGER_LOG_COMMIT IAM (ledger-log-commit-policy.ts, written down, refused today)", async () => {
  const { logKeys, logUserIndex } = await import("../../../src/session-ingest/ledger-log.ts");
  const { logStreamRegistryKey } = await import("../../../src/session-ingest/ledger-log-materialize.ts");
  const { outcomeKey, receiptDir } = await import("../../../src/session-ingest/async-admission.ts");
  const { logCommitProofKey, logModeNonProdKey } = await import("../../../src/session-ingest/ledger-log-stream-ops.ts");
  const P = await import("../ledger-log-commit-policy.ts");
  const tenant = { orgId: "org-a", workspaceId: "w1", userId: "u1" };
  const k = logKeys(TENANT_KEY_BASE, tenant, "origin-1");
  const at = (key: string) => `${bucketArn}/${key}`;
  const dir = receiptDir(TENANT_KEY_BASE, tenant, "origin-1", `rhr_${"a".repeat(64)}`);
  const logObjects = [k.entry(0), k.entry(5), k.checkpoint(64), k.head, k.payload("f".repeat(64)), k.marker(5), k.closed, k.skipped("b1"), `${k.root}/stream.json`].map(at);
  const ctx = { ...tls, "aws:PrincipalArn": consumerRoleArn };
  const withLog = [...transcriptBucketPolicy({ bucketArn, keyArn, eraserArn, accountId, bufferedGcRoleArn: gcRoleArn, uploadInbox: roles }),
    ...uploadAdmissionBucketStatements({ bucketArn, consumerRoleArn, promotionObjects: srvWriterObjects(bucketArn), ledgerLogCommit: true })] as Statement[];

  it("off (the default, and the only accepted value) renders the consumer's statements byte-for-byte as before", () => {
    expect(uploadAdmissionBucketStatements({ bucketArn, consumerRoleArn, promotionObjects: srvWriterObjects(bucketArn), ledgerLogCommit: false })).toEqual(consumerBucket);
    const refuse = (why: string): never => { throw new Error(why); };
    expect(() => assertUploadAdmissionInputs({ direct: "on", ledgerLogCommit: "off" }, true, refuse)).not.toThrow();
    for (const bad of ["on", "ON", true, ""]) expect(() => assertUploadAdmissionInputs({ direct: "on", ledgerLogCommit: bad }, true, refuse)).toThrow(/ledgerLogCommit must be "off"/);
  });

  it("the globs match the keys the code writes (ledger-log.ts, the registry, the receipt outcomes, the markers)", () => {
    for (const key of logObjects) expect(glob(at(P.LEDGER_LOG_OBJECTS), key)).toBe(true);
    expect(glob(at(P.LEDGER_LOG_PAYLOADS), at(k.payload("f".repeat(64))))).toBe(true);
    expect(glob(at(P.LEDGER_LOG_PAYLOADS), at(k.entry(1)))).toBe(false);
    expect(glob(at(P.LEDGER_LOG_ENTRIES), at(k.entry(0)))).toBe(true);
    expect(glob(at(P.LEDGER_LOG_REGISTRY), at(logStreamRegistryKey(TENANT_KEY_BASE, tenant, "origin-1")))).toBe(true);
    expect(glob(at(P.LEDGER_LOG_ADMITTED_OUTCOMES), at(outcomeKey(dir, "admitted")))).toBe(true);
    expect(glob(at(P.LEDGER_LOG_ADMITTED_OUTCOMES), at(outcomeKey(dir, "refused")))).toBe(false);
    expect(glob(at(P.LEDGER_LOG_OUTCOMES), at(outcomeKey(dir, "refused")))).toBe(true);
    expect(glob(at(P.LEDGER_LOG_LEGACY_BATCHES), at(s3LedgerKeys(TENANT_KEY_BASE, tenant).batch("origin-1", "b1")))).toBe(true);
    expect([...P.LEDGER_LOG_MARKERS]).toEqual([logCommitProofKey(TENANT_KEY_BASE), logModeNonProdKey(TENANT_KEY_BASE)]);
    // The user's stream index sits BESIDE ledger/log/, so the stream glob does not cover it: its own glob does.
    expect(k.index.startsWith(logUserIndex(TENANT_KEY_BASE, tenant))).toBe(true);
    expect(glob(at(P.LEDGER_LOG_OBJECTS), at(k.index))).toBe(false);
    expect(glob(at(P.LEDGER_LOG_INDEX), at(k.index))).toBe(true);
    expect(glob(at(P.LEDGER_LOG_INDEX), at(k.entry(0)))).toBe(false);
  });

  it("the stream index stands on its own: the consumer Get/Put/List and the operator Get/Put plus its KMS context, nothing else", () => {
    const idx = at(k.index);
    // The consumer, from this file's statements alone (not via UploadAdmissionPromotes), and its bucket-wide list.
    const own = P.ledgerLogCommitConsumerStatements({ bucketArn, consumerRoleArn }) as Statement[];
    for (const action of ["s3:GetObject", "s3:PutObject"]) {
      expect(own.some((s) => s.Effect === "Allow" && matches(s, action, idx, ctx))).toBe(true);
      expect(allowed([], withLog, action, idx, ctx)).toBe(true);
    }
    expect(own.some((s) => s.Effect === "Allow" && matches(s, "s3:DeleteObject", idx, ctx))).toBe(false);
    expect(allowed([], withLog, "s3:ListBucket", bucketArn, { ...ctx, "s3:prefix": logUserIndex(TENANT_KEY_BASE, tenant) })).toBe(true);
    // The operator: HEAD/GET and create-if-absent PUT (switch, migrate-registry, backfill-index), never DELETE.
    const operatorRoleArn = `arn:aws:iam::${accountId}:role/synthetic-ledger-log-operator`;
    const st = P.ledgerLogOperatorStatements({ bucketArn, operatorRoleArn }) as Statement[];
    const octx = { ...tls, "aws:PrincipalArn": operatorRoleArn };
    const can = (action: string, key: string) => st.some((s) => s.Effect === "Allow" && matches(s, action, key, octx));
    expect(can("s3:GetObject", idx)).toBe(true);
    expect(can("s3:PutObject", idx)).toBe(true);
    expect(can("s3:DeleteObject", idx)).toBe(false);
    const ctxArns = P.ledgerLogOperatorKeyStatement({ region, accountId, bucketName, operatorRoleArn }).Condition.StringLike["kms:EncryptionContext:aws:s3:arn"];
    expect(ctxArns.some((g: string) => glob(g, `arn:aws:s3:::${bucketName}/${k.index}`))).toBe(true);
    // Still never a payload, for the operator's key either.
    expect(ctxArns.some((g: string) => glob(g, `arn:aws:s3:::${bucketName}/${k.payload("f".repeat(64))}`))).toBe(false);
  });

  it("on (were it accepted): the consumer reads and writes every log object and the registry; deletes stay walled off by OnlyTheEraserDeletes until its carve-out lands", () => {
    for (const key of logObjects) for (const action of ["s3:GetObject", "s3:PutObject"]) expect(allowed([], withLog, action, key, ctx)).toBe(true);
    expect(allowed([], withLog, "s3:PutObject", at(logStreamRegistryKey(TENANT_KEY_BASE, tenant, "origin-1")), ctx)).toBe(true);
    expect(allowed([], withLog, "s3:PutObject", at(outcomeKey(dir, "refused")), ctx)).toBe(true);
    // Granted, but the bucket's eraser-only deny still refuses: the documented carve-out is the remaining step.
    for (const key of [at(k.payload("f".repeat(64))), at(outcomeKey(dir, "admitted"))]) {
      expect(withLog.some((s) => s.Effect === "Allow" && matches(s, "s3:DeleteObject", key, ctx))).toBe(true);
      expect(allowed([], withLog, "s3:DeleteObject", key, ctx)).toBe(false);
    }
    // Nothing beyond the log: no entry deletes, no other principal.
    expect(withLog.some((s) => s.Effect === "Allow" && matches(s, "s3:DeleteObject", at(k.entry(1)), ctx))).toBe(false);
    expect(allowed([], withLog, "s3:GetObject", logObjects[0]!, { ...ctx, "aws:PrincipalArn": pipelineRoleArn })).toBe(false);
    expect(P.ledgerLogCommitConsumerStatements({ bucketArn, consumerRoleArn }).map((s) => s.Sid)).toEqual([...P.LEDGER_LOG_CONSUMER_SIDS]);
  });

  it("the operator statements: drain reads, entry 0 / close / identity / registry writes, registry deletes only; KMS via S3 only", () => {
    const operatorRoleArn = `arn:aws:iam::${accountId}:role/synthetic-ledger-log-operator`;
    const st = P.ledgerLogOperatorStatements({ bucketArn, operatorRoleArn }) as Statement[];
    const octx = { ...tls, "aws:PrincipalArn": operatorRoleArn };
    const can = (action: string, key: string) => st.some((s) => s.Effect === "Allow" && matches(s, action, key, octx));
    expect(st.map((s) => s.Sid)).toEqual([...P.LEDGER_LOG_OPERATOR_SIDS]);
    expect(can("s3:GetObject", at(s3LedgerKeys(TENANT_KEY_BASE, tenant).batch("origin-1", "b1")))).toBe(true);
    for (const key of [k.entry(0), k.closed, `${k.root}/stream.json`, logStreamRegistryKey(TENANT_KEY_BASE, tenant, "origin-1")]) expect(can("s3:PutObject", at(key))).toBe(true);
    expect(can("s3:PutObject", at(k.payload("f".repeat(64))))).toBe(false);
    // Reads the control objects, never a payload (session records).
    for (const x of [k.entry(0), k.checkpoint(64), k.head, k.closed, `${k.root}/stream.json`]) expect(can("s3:GetObject", at(x))).toBe(true);
    expect(can("s3:GetObject", at(k.payload("f".repeat(64))))).toBe(false);
    // ListBucket is a plain allow (no s3:prefix condition): a GET/HEAD carries no s3:prefix, and S3 answers 404 for a
    // missing key only to a ListBucket holder, so the request context of a read (no prefix) must match it.
    expect(can("s3:ListBucket", bucketArn)).toBe(true);
    expect(st.find((s) => s.Sid === "LedgerLogOperatorLists")).toEqual({ Sid: "LedgerLogOperatorLists", Effect: "Allow", Principal: { AWS: operatorRoleArn }, Action: ["s3:ListBucket"], Resource: bucketArn });
    expect(can("s3:DeleteObject", at(logStreamRegistryKey(TENANT_KEY_BASE, tenant, "origin-1")))).toBe(true);
    expect(can("s3:DeleteObject", at(k.entry(0)))).toBe(false);
    const key = P.ledgerLogOperatorKeyStatement({ region, accountId, bucketName, operatorRoleArn });
    expect(key.Condition.StringEquals).toEqual({ "kms:ViaService": `s3.${region}.amazonaws.com`, "kms:CallerAccount": accountId });
  });
});
