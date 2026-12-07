/** EventBridge/portable Node entry. Either reviewed mode arms the existing schedule. */
import {BufferedGcDiagnostics,type BufferedGcPhase} from "./buffered-gc.ts";
import { directTurnFenceDrainEnabled } from "./buffered-gc-job.ts";
export function gcEnabled(env:NodeJS.ProcessEnv):boolean{
 const v=env.INGEST_GC_ENABLED??"false";if(v!=="true"&&v!=="false")throw Error("gc_enabled_invalid");return v==="true";
}
export async function handler(_event:unknown={},_context?:unknown){
 const buffered = gcEnabled(process.env);
 const direct = directTurnFenceDrainEnabled(process.env);
 if(!buffered && !direct)return{enabled:false};
 const diagnostics=new BufferedGcDiagnostics();
 const name=process.env.AWS_LAMBDA_FUNCTION_NAME??"buffered-gc";
 const metric=(healthy:number,counts:Record<string,number>,phase?:BufferedGcPhase)=>{
  const metrics=[{Name:"Healthy",Unit:"Count"}];
  const directMetrics:Record<string,number>={};
  if(direct){
   metrics.push({Name:"DirectTurnFenceHealthy",Unit:"Count"});
   directMetrics.DirectTurnFenceHealthy=Number(diagnostics.directTurnFenceHealthy);
   const age=diagnostics.directTurnFenceHandoffAgeSeconds;
   if(age!==undefined){
    metrics.push({Name:"DirectTurnFenceHandoffAgeSeconds",Unit:"Seconds"});
    directMetrics.DirectTurnFenceHandoffAgeSeconds=age;
   }
   const purgeAge=diagnostics.directTurnManagedPurgeAgeSeconds;
   if(purgeAge!==undefined){
    metrics.push({Name:"DirectTurnManagedPurgeAgeSeconds",Unit:"Seconds"});
    directMetrics.DirectTurnManagedPurgeAgeSeconds=purgeAge;
   }
  }
  console.log(JSON.stringify({
   _aws:{Timestamp:Date.now(),CloudWatchMetrics:[{Namespace:"96Bulls/BufferedGc",Dimensions:[["FunctionName"]],Metrics:metrics}]},
   FunctionName:/^[A-Za-z0-9_-]{1,64}$/.test(name)?name:"buffered-gc",Healthy:healthy,
   ...directMetrics,...counts,...(phase?{GcPhase:phase}:{}),
  }));
 };
 try{
  const {runBufferedGcJob}=await import("./buffered-gc-job.ts");
  const result=await runBufferedGcJob(process.env,{},diagnostics,buffered);
  const healthy=buffered || diagnostics.directTurnFenceHealthy;
  metric(Number(healthy),result);return{enabled:true,...result};
 }catch(e){
  const code=typeof(e as any)?.code==="string"&&/^[A-Za-z0-9_]{1,64}$/.test((e as any).code)?(e as any).code:"gc_failed";
  metric(0,{failed:1},diagnostics.failurePhase(e));throw Error("buffered_gc_"+code);
 }
}

// Portable job export used by offline container/bundle proofs; the Lambda handler
// never accepts factories or credentials from its invocation payload.
export {runBufferedGcJob} from "./buffered-gc-job.ts";
