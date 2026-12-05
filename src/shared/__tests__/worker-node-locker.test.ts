import {test,expect} from 'bun:test';
import {workerBindings,workerStageDeps,type WorkerOptions} from '../worker.ts';
import {vendorBindings} from '../env.ts';
import {rawStoreFromEnv,handleStageQueue,STAGE_REGISTRY} from '../vendor.ts';
const saved={...process.env};
const env={LOCKER_PROVIDER:'azure',LOCKER_BUCKET:'sessions',LOCKER_AZURE_ACCOUNT:'fixtureaccount',LOCKER_AZURE_AUTH:'sas-socket',LOCKER_AZURE_SAS_SOCKET:'/run/proof/lease.sock',PIPELINE_KEY_PREFIX:'96bulls',PIPELINE_ORG_FROM_PREFIX:'true'};
async function under(work:()=>unknown){try{for(const k of Object.keys(process.env))if(/^(LOCKER_|PIPELINE_RAW_|PIPELINE_ORG_|TENANT_)/.test(k))delete process.env[k];Object.assign(process.env,env);return await work();}finally{for(const k of Object.keys(process.env))if(!(k in saved))delete process.env[k];Object.assign(process.env,saved);}}
const handler=async()=>({status:'skipped' as const,reason:'synthetic'});
const base=()=>({service:'synthetic-custom-worker',nodeLocker:'custom-stages',stages:['summary-short'],handlers:()=>({'summary-short':handler})}) satisfies WorkerOptions;
test('Node capability requires exact nonempty complete handlers and no default implementations',async()=>under(()=>{
 const opts=base(),handlers=opts.handlers();const bound=workerBindings(opts,handlers);expect(rawStoreFromEnv(bound as never)).toBeUndefined();expect(Object.keys(bound).some(k=>k.startsWith('PIPELINE_RAW_'))).toBe(false);
 for(const [patch,h] of [[{stages:[]},{}],[{stages:['summary-short','summary-short']},handlers],[{},{}],[{}, {'summary-short':handler,'status-classify':handler}],[{}, {'summary-short':undefined}],[{impl:()=>({})},handlers],[{ownLocker:true},handlers],[{nodeLocker:'other'},handlers],[{stages:['unknown']},{unknown:handler}] ] as const)expect(()=>workerBindings({...opts,...patch} as never,h as never)).toThrow();
}));
test('Generic vendored raw routes remain held; node capability cannot enable brief/analysis/erase implicitly',async()=>under(()=>{
 expect(()=>vendorBindings()).toThrow('sas-socket');expect(()=>workerBindings({stages:['object-landed']})).toThrow('sas-socket');expect(()=>workerBindings({ownLocker:true,stages:['summary-short']})).toThrow('only for a worker that claims no stage');
}));
test('Only complete claimed functions are exposed, custom handler runs; unclaimed vendored work quarantines',async()=>under(async()=>{
 let called=0,quarantined=0;const db={query:async(text:string)=>{if(text.includes('pipeline_dead_letters'))quarantined++;return {rows:[]};}} as never;
 const opts={...base(),handlers:()=>({'summary-short':async()=>{called++;}})};const deps=workerStageDeps(opts,db,()=>undefined,{backend:'postgres',send:async()=>{},sendBatch:async()=>{}});
 expect(Object.keys(deps.handlers)).toEqual(['summary-short']);await deps.handlers['summary-short']!({} as never,{} as never,1);expect(called).toBe(1);
 for(const stage of ['object-landed','file-normalize','search-index','status-classify'] as const)expect(deps.handlers[stage]).toBeUndefined();
 let ack=0;deps.deadLetters={quarantine:async()=>{quarantined++;return {id:'held',deadCount:1};},list:async()=>[],claimForReplay:async()=>false,releaseReplay:async()=>{},resolve:async()=>{}} as never;deps.sink={kind:'synthetic',record:async()=>{},byTrace:async()=>({})} as never;
 await handleStageQueue({queue:'relayhistory-pipeline-object-landed',messages:[{body:{v:1,stage:'object-landed',ctx:{traceId:'01a188e1-ef86-7b16-938a-e91b6b78643b',orgId:'o',workspaceId:'w'},workKey:'k',payload:{}},attempts:1,ack(){ack++;},retry(){throw Error('unexpected retry');}}]} as never,deps);expect(quarantined).toBe(1);expect(ack).toBe(1);expect(called).toBe(1);
}));
for(const service of ['bob-costas','referee','hoopdb'])test(`actual ${service} startup + actual custom handlers use native SAS lease and refresh`,async()=>{
 const proc=Bun.spawn([process.execPath,new URL('./worker-node-startup.fixture.ts',import.meta.url).pathname,service],{cwd:process.cwd(),env:{PATH:process.env.PATH,HOME:process.env.HOME},stdout:'pipe',stderr:'pipe'});const deadline=setTimeout(()=>proc.kill(9),10000);try{const [out,err,code]=await Promise.all([new Response(proc.stdout).text(),new Response(proc.stderr).text(),proc.exited]);expect({code,err}).toEqual({code:0,err:''});const receipt=out.split('\n').filter(x=>x.startsWith('{')).map(x=>JSON.parse(x)).find(x=>x.schema==='synthetic-node-stage-startup/v1');expect(receipt).toBeDefined();expect(receipt.healthReady).toBe(true);expect(receipt.leaseFetches).toBe(2);expect(receipt.cloudCalls).toBe(0);expect(out).not.toContain('sv=');expect(out).not.toContain('SUMMARY_MASTER_KEYS');}finally{clearTimeout(deadline);if(proc.exitCode===null)proc.kill(9);}
},12000);
test('generic S3 startup retains implementation-before-handler order and original fallback surface',async()=>under(()=>{
 for(const k of Object.keys(process.env))if(k.startsWith('LOCKER_AZURE_'))delete process.env[k];Object.assign(process.env,{LOCKER_PROVIDER:'s3',LOCKER_ACCESS_KEY_ID:'synthetic',LOCKER_SECRET_ACCESS_KEY:'synthetic'});
 const calls:string[]=[];const opts:WorkerOptions={service:'synthetic-generic',stages:['status-classify'],impl:()=>{calls.push('impl');return {index:{upsertRawPointer:async()=>{}}};},handlers:()=>{calls.push('handlers');return {'status-classify':handler};}};
 const deps=workerStageDeps(opts,{} as never,()=>undefined,{backend:'postgres',send:async()=>{},sendBatch:async()=>{}});expect(calls).toEqual(['impl','handlers']);expect(Object.keys(deps.handlers).sort()).toEqual(['object-landed','search-index','session-indexed','status-classify']);expect(workerBindings(opts).PIPELINE_RAW_PROVIDER).toBe('s3');
}));
test('all three custom-stage workers retain the prior filesystem refusal',async()=>under(()=>{
 for(const k of Object.keys(process.env))if(k.startsWith('LOCKER_AZURE_'))delete process.env[k];Object.assign(process.env,{LOCKER_PROVIDER:'fs',LOCKER_FS_ROOT:'/tmp/synthetic-node-stage-fs',ENVIRONMENT:'local',RELAYHISTORY_SELFHOST_PIPELINE_CONSUMER:'true'});
 for(const stages of [['summary-short','summary-long'],['status-classify'],['object-landed','session-indexed','backfill-activation']]){const handlers=Object.fromEntries(stages.map(stage=>[stage,handler]));expect(()=>workerBindings({...base(),stages} as never,handlers as never)).toThrow('LOCKER_PROVIDER=fs is not available to the vendored pipeline routes');}
}));
for(const service of ['bob-costas','referee','hoopdb'])test(`actual ${service} processes valid SAS manifest and persists product effects`,async()=>{
 const proc=Bun.spawn([process.execPath,new URL('./worker-node-startup.fixture.ts',import.meta.url).pathname,service,'positive'],{cwd:process.cwd(),env:{PATH:process.env.PATH,HOME:process.env.HOME},stdout:'pipe',stderr:'pipe'});const deadline=setTimeout(()=>proc.kill(9),10000);try{const [out,err,code]=await Promise.all([new Response(proc.stdout).text(),new Response(proc.stderr).text(),proc.exited]);expect({code,err,out:code===0?'':out}).toEqual({code:0,err:'',out:''});const receipt=out.split('\n').filter(x=>x.startsWith('{')).map(x=>JSON.parse(x)).find(x=>x.schema==='synthetic-node-stage-startup/v1');expect(receipt.productEffects.positiveManifestValidated).toBe(true);expect(receipt.rotatedSasUsed).toBe(true);if(service==='bob-costas'){expect(receipt.productEffects.summaryCiphertextPuts).toBe(2);expect(receipt.productEffects.summarySqlPointers).toBe(2);}if(service==='referee'){expect(receipt.productEffects.refereeSqlVerdicts).toBe(1);expect(receipt.productEffects.refereeSqlWrites).toBe(2);}if(service==='hoopdb'){expect(receipt.productEffects.azurePointerUpserts).toBe(2);expect(receipt.productEffects.persistedAzurePointers).toBe(1);}expect(out).not.toContain('sv=');}finally{clearTimeout(deadline);if(proc.exitCode===null)proc.kill(9);}
},12000);
