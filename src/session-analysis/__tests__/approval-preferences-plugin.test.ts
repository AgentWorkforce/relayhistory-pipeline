import * as processor from "../processor.ts";
import { analysisConfig, analysisTick } from "../worker.ts";
import { describe, expect, test, spyOn } from "bun:test";
import { approvalPreferencesPluginEnabled, approvalPreferencesPluginHook, approvalPreferencesRuntimeFromEnv,
  APPROVAL_PREFERENCES_PLUGIN_MANIFEST } from "../approval-preferences-plugin.ts";
import { pipelinePluginManifest, type PipelinePluginPolicy } from "../pipeline-plugins.ts";
import type { AnalysisJob } from "../processor.ts";
import { analysisTickDeps } from "../runtime-deps.ts";
const org="11111111-1111-4111-8111-111111111111",workspace="22222222-2222-4222-8222-222222222222";
const job={orgId:org,workspaceId:workspace} as AnalysisJob;
const env={PIPELINE_PLUGIN_APPROVAL_PREFERENCES_ENABLED:"true",APPROVAL_PREFERENCES_CONTROL_URL:"https://control.example.test",
  APPROVAL_PREFERENCES_SERVICE_TOKEN:"test-only-secret",PIPELINE_PLUGIN_APPROVAL_PREFERENCES_SCOPES:`${org}:${workspace}`};
const allow:PipelinePluginPolicy={enabled:async()=>true,admit:async()=>true};

describe("approval preferences managed adapter",()=>{
  test("registry and flags: exact true, explicit scopes and configured HTTPS seam",()=>{
    expect(pipelinePluginManifest("approval-preferences")).toBe(APPROVAL_PREFERENCES_PLUGIN_MANIFEST);
    expect(approvalPreferencesRuntimeFromEnv({})).toBeNull();
    for(const value of ["","1","TRUE","true "]) expect(approvalPreferencesPluginEnabled({PIPELINE_PLUGIN_APPROVAL_PREFERENCES_ENABLED:value})).toBe(false);
    for(const rawUrl of ["http://control.example.test","https://user:pass@control.example.test","https://control.example.test/path","https://control.example.test?x=y"]) {
      expect(approvalPreferencesRuntimeFromEnv({...env,APPROVAL_PREFERENCES_CONTROL_URL:rawUrl})).toBeNull();
    }
    for(const scopes of ["","invalid",`${org}:${workspace},invalid`]) expect(approvalPreferencesRuntimeFromEnv({...env,PIPELINE_PLUGIN_APPROVAL_PREFERENCES_SCOPES:scopes})).toBeNull();
    const deps=analysisTickDeps({env,db:{} as never,store:{} as never,transact:async()=>undefined as never,bucket:"b",region:"r",keyPrefix:"p",modelKey:null});
    expect(deps.approvalPreferencesPlugin).toBeDefined();
    expect(deps.relayfactsPlugin).toBeUndefined();
  });

  test("only pinned tenant IDs and bounded limit cross HTTP; no transcript or analysis",async()=>{
    const sent:Array<{url:string;init:RequestInit}>=[];
    const runtime=approvalPreferencesRuntimeFromEnv(env,(async(url,init)=>{sent.push({url:String(url),init:init!});return new Response("{}",{status:200});}) as typeof fetch)!;
    const counts:Record<string,number>={};
    const hook=approvalPreferencesPluginHook(runtime,counts);
    await hook({...job,transcript:"private"} as AnalysisJob);
    await hook(job);
    await hook({...job,workspaceId:"33333333-3333-4333-8333-333333333333"});
    expect(sent.length).toBe(1);
    expect(sent[0]!.url).toBe("https://control.example.test/internal/v1/delegation/approval-preferences/sweep");
    expect(JSON.parse(sent[0]!.init.body as string)).toEqual({org_id:org,workspace_id:workspace,limit:200});
    expect(sent[0]!.init.redirect).toBe("error"); expect(sent[0]!.init.signal).toBeInstanceOf(AbortSignal);
    expect(counts).toEqual({plugin_approval_preferences_swept:1,plugin_approval_preferences_control_off:1});
  });

  test("callbacks cannot mutate job tenant, admissions or writer tenant",async()=>{
    const mutable={...job};
    const seen:string[]=[];
    const policy:PipelinePluginPolicy={
      enabled:async scope=>{(scope as {orgId:string}).orgId="evil";mutable.workspaceId="evil";return true;},
      admit:async input=>{seen.push(input.scope.workspaceId);(input.scope as {workspaceId:string}).workspaceId="evil";return true;},
    };
    await approvalPreferencesPluginHook({policy,sweep:async scope=>{seen.push(scope.orgId,scope.workspaceId);}},{})(mutable);
    expect(seen).toEqual([workspace,org,workspace]);
  });

  test("policy refusal, exceptions and control outages are contained",async()=>{
    for(const policy of [{enabled:async()=>false,admit:async()=>true},{enabled:async()=>true,admit:async()=>false},
      {enabled:async()=>{throw new Error("policy down");},admit:async()=>true}]) {
      let writes=0;await approvalPreferencesPluginHook({policy,sweep:async()=>{writes++;}},{})(job);expect(writes).toBe(0);
    }
    for(const fetchImpl of [async()=>new Response("private error",{status:503}),async()=>{throw new Error("network");}]) {
      const runtime=approvalPreferencesRuntimeFromEnv(env,fetchImpl as typeof fetch)!;
      const counts={completed:1};await approvalPreferencesPluginHook(runtime,counts)(job);
      expect(counts).toEqual({completed:1,plugin_approval_preferences_failed:1});
    }
    let calls=0;const hook=approvalPreferencesPluginHook({policy:allow,sweep:async()=>{calls++;}},{});
    for(let i=0;i<10;i++) await hook({...job,workspaceId:String(i)});
    expect(calls).toBe(4);
  });
});


test("real analysis tick contains preference failure and still runs overlap",async()=>{
  const seen:string[]=[];
  let next=0;
  const run=spyOn(processor,"runAnalysisJob").mockImplementation(async(_store,deps)=>{
    if(next++>0)return "idle";
    await deps.onCompleted!(job,{result:{analysis:{}}} as never);
    return "completed";
  });
  try {
    const counts=await analysisTick({
      config:{...analysisConfig({SESSION_ANALYSIS_ENABLED:"true"}),batch:2},
      db:{query:async()=>({rows:[]})} as never,store:{} as never,canonical:{} as never,
      transport:{complete:async()=>{throw new Error("unexpected model");}},
      approvalPreferencesPlugin:{policy:allow,sweep:async()=>{seen.push("preferences");throw new Error("down");}},
      overlap:{forTick:()=>({session:async()=>{seen.push("overlap");},poll:async()=>{}})} as never,
    })();
    expect(seen).toEqual(["preferences","overlap"]);
    expect(counts).toMatchObject({completed:1,plugin_approval_preferences_failed:1});
  } finally {run.mockRestore();}
});


test("disabled or quota-refused scopes cannot starve an admitted canary",async()=>{
  const written:string[]=[];
  const hook=approvalPreferencesPluginHook({
    policy:{enabled:async scope=>!scope.workspaceId.startsWith("disabled"),
      admit:async ({scope})=>!scope.workspaceId.startsWith("quota")},
    sweep:async scope=>{written.push(scope.workspaceId);},
  },{});
  for(const scope of ["disabled-1","disabled-2","disabled-3","disabled-4","quota-1","quota-2","quota-3","quota-4",workspace,workspace]) {
    await hook({...job,workspaceId:scope});
  }
  expect(written).toEqual([workspace]);
});

test("concurrent admissions and failed requests still consume at most four attempts",async()=>{
  let attempts=0;
  const hook=approvalPreferencesPluginHook({policy:allow,sweep:async()=>{attempts++;throw new Error("unavailable");}},{});
  await Promise.all(Array.from({length:10},(_,i)=>hook({...job,workspaceId:String(i)})));
  expect(attempts).toBe(4);
});
