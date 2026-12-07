import {afterEach,beforeEach,expect,spyOn,test} from 'bun:test';
import {BufferedGcDiagnostics,BufferedGcError,bufferedGcTick,collectBufferedTicket,sqlBufferedGcLedger} from '../buffered-gc.ts';
import {directTurnFenceDrainEnabled,runBufferedGcJob,type GcJobOverrides} from '../buffered-gc-job.ts';
import {handler} from '../buffered-gc-lambda.ts';
import {SemanticPostgresExecutor,type SemanticQueryContext} from '../../search-features/semantic-copy-postgres.ts';
import {derivedSchemaAssets} from '../../session-pipeline/derived-schema.ts';
import type {BufferedGcTicket} from '../buffered-protocol.ts';
import {MinioShapedS3} from './portable-fakes.ts';
import {VersionedMemoryStore} from './versioned-store.ts';

const uuid=(n:number)=>'00000000-0000-4000-8000-'+String(n).padStart(12,'0');
const ticket=():BufferedGcTicket=>({key:'96bulls/synthetic/buffered-batches/v1/ws=w/m=srv_'+'0'.repeat(32)+'/b='+'1'.repeat(32)+'-'+'2'.repeat(16)+'-'+'3'.repeat(32)+'.staged.ndjson.zst',sha256:'a'.repeat(64),bytes:10,groupOrdinals:[[0]],stageToken:uuid(1),claimToken:uuid(2),leaseToken:uuid(3),rowVersion:'2',resetEpoch:'0',receiptState:'acknowledged',phase:'cleanup',cleanupState:'retired',keepOrdinals:[],keepGroupIndexes:[]});
const ACCOUNT='111122223333',REF='abcdefghijklmnopqrst';
const env={INGEST_GC_AWS_ACCOUNT_ID:ACCOUNT,INGEST_GC_SUPABASE_PROJECT_REF:REF,AWS_REGION:'us-east-1',HOOPDB_DB_MODE:'supabase',INGEST_GC_BUCKET:'synthetic-bucket',INGEST_GC_KMS_KEY_ARN:`arn:aws:kms:us-east-1:${ACCOUNT}:key/11111111-1111-4111-8111-111111111111`,INGEST_GC_SECRET_ARN:`arn:aws:secretsmanager:us-east-1:${ACCOUNT}:secret:96bulls/prod/buffered-gc-abcdef`,INGEST_GC_EXPECT_GENERATION:'a'.repeat(64),INGEST_GC_BATCH_LIMIT:'5'};
const privateMarker='synthetic-private-diagnostic-canary';
const url=`postgresql://bulls96_session_ingest.${REF}:${privateMarker}@aws-0-us-east-1.pooler.supabase.com:5432/postgres?sslmode=require`;
const assets=async()=>({expected:{names:['synthetic'],generation:env.INGEST_GC_EXPECT_GENERATION},verifiers:{searchWorker:'SELECT 1;',tokenVerifier:'SELECT 2;',ingestSeeder:'SELECT 3;',ingest:'SELECT 4;'}});
const error=()=>Object.assign(new Error(privateMarker),{code:'57014',phase:privateMarker,GcPhase:privateMarker});
let restore:Array<()=>void>=[];
beforeEach(()=>{
 // Test process is launched with a clean, credential-free environment. These are synthetic RAM-only fixtures.
 for(const [key,value] of Object.entries({AWS_ACCESS_KEY_ID:'ASIA'+'A'.repeat(16),AWS_SECRET_ACCESS_KEY:privateMarker,AWS_SESSION_TOKEN:privateMarker})){
  const old=process.env[key];process.env[key]=value;restore.push(()=>{if(old===undefined)delete process.env[key];else process.env[key]=old});
 }
 const fetcher=spyOn(globalThis,'fetch').mockImplementation(async()=>{throw Error('network forbidden')});restore.push(()=>fetcher.mockRestore());
});
afterEach(()=>{for(const reset of restore.reverse())reset();restore=[]});
function queries(failAt?:string,failure=error(),onCall?:(phase:string,context:SemanticQueryContext)=>void|Promise<void>){
 const calls:string[]=[];
 const query=spyOn(SemanticPostgresExecutor.prototype,'queryBounded').mockImplementation(async(sql:string,_args:unknown[]|undefined,context:SemanticQueryContext)=>{
  calls.push(sql);
  const phase=sql.startsWith('SELECT current_user')?'role_check':sql.startsWith('SET LOCAL hoopdb.db_mode')?'readiness':sql.includes('ingest_buffer_gc_claim')?'claim':
    sql.includes('ingest_direct_turn_fanout_claim')?'fanout':sql.includes('ingest_direct_turn_fanout_checkpoint')?'checkpoint':
    sql.includes('ingest_direct_turn_handoff_age')?'age':sql.includes('ingest_managed_turn_purge_age')?'purge_age':'other';
  if(phase===failAt)throw failure;
  await onCall?.(phase,context);
  return {rows:phase==='role_check'?[{me:'bulls96_session_ingest',session:'bulls96_session_ingest'}]:
    phase==='claim'?[{result:{tickets:[]}}]:phase==='fanout'?[{jobs:[]}]:phase==='checkpoint'?[{ready:true}]:
    phase==='age'?[{seconds:321}]:phase==='purge_age'?[{seconds:420}]:[]};
 });restore.push(()=>query.mockRestore());return calls;
}
function factories(end:()=>Promise<void>=async()=>{}):GcJobOverrides{
 return {assets,secret:async()=>JSON.stringify({hoopdb_url:url}),pool:()=>({options:{connectionTimeoutMillis:1000},on(){},end} as never),store:()=>new VersionedMemoryStore(),eraser:()=>({} as never)};
}
const cleanupClaims=(calls:string[])=>calls.flatMap((sql)=>{
 const claim=/^SELECT sessions\.(ingest_buffer_gc_claim|ingest_direct_turn_fanout_claim)\(/.exec(sql);
 return claim ? [claim[1]] : [];
});
const bufferedClaims=Array<string>(5).fill('ingest_buffer_gc_claim');

test('the fence drain requires exact opt-in and can run without buffered GC', async () => {
 for (const flag of [undefined, "false", "1", "TRUE", " true"]) {
  expect(directTurnFenceDrainEnabled({...env, INGEST_DIRECT_TURNS_FENCE_DRAIN:flag})).toBe(false);
 }
 const calls=queries();
 const f=factories();
 f.eraser=()=>{throw Error("unexpected buffered eraser")};
 expect(await runBufferedGcJob({...env,INGEST_DIRECT_TURNS_FENCE_DRAIN:"true"},f,undefined,false))
   .toEqual({examined:0,finished:0,deferred:0,directTurnFences:0,directTurnFenceFailures:0});
 expect(calls.some(s=>s.includes('ingest_direct_turn_fanout_checkpoint'))).toBe(true);
 expect(calls.some(s=>s.includes('ingest_buffer_gc_claim'))).toBe(false);
});

test('a timed out fence drain preserves the completed buffered tick', async () => {
 const now=spyOn(Date,'now').mockReturnValue(1000);restore.push(()=>now.mockRestore());
 let fanoutContext:SemanticQueryContext|undefined;
 let claims=0;
 const calls=queries(undefined,undefined,async(phase,context)=>{
  if(phase==='claim'&&++claims===bufferedClaims.length)now.mockReturnValue(5980);
  if(phase==='fanout'){
   fanoutContext=context;
   await new Promise<never>((_,reject)=>{
    context.signal.addEventListener('abort',()=>reject(context.signal.reason),{once:true});
   });
  }
 });
 expect(await runBufferedGcJob({...env,INGEST_GC_BUDGET_MS:'5000',INGEST_DIRECT_TURNS_FENCE_DRAIN:'true'},factories()))
   .toEqual({examined:0,finished:0,deferred:0,directTurnFences:0,directTurnFenceFailures:1});
 expect(cleanupClaims(calls)).toEqual([...bufferedClaims,'ingest_direct_turn_fanout_claim']);
 expect(fanoutContext?.deadline).toBe(6000);
 expect(fanoutContext?.signal.reason).toMatchObject({name:'TimeoutError'});
});

test('the drain defers when shared setup exhausts the invocation budget', async () => {
 const now=spyOn(Date,'now').mockReturnValue(1000);restore.push(()=>now.mockRestore());
 const calls=queries(undefined,undefined,(phase)=>{
  if(phase==='readiness')now.mockReturnValue(6000);
 });
 expect(await runBufferedGcJob({...env,INGEST_GC_BUDGET_MS:'5000',INGEST_DIRECT_TURNS_FENCE_DRAIN:'true'},factories(),undefined,false))
   .toEqual({examined:0,finished:0,deferred:0,directTurnFences:0,directTurnFenceFailures:1});
 expect(cleanupClaims(calls)).toEqual([]);
});

test('the buffered deadline reserves about eight seconds for enabled G6', async () => {
 const now=spyOn(Date,'now').mockReturnValue(1000);restore.push(()=>now.mockRestore());
 const cap = new AbortController();
 const original = AbortSignal.timeout.bind(AbortSignal);
 const timeout=spyOn(AbortSignal,'timeout').mockImplementation(ms=>ms===36_500?cap.signal:original(ms));
 restore.push(()=>timeout.mockRestore());
 const diagnostics=new BufferedGcDiagnostics();
 let bufferedDeadline:number|undefined;
 const calls=queries(undefined,undefined,(phase,context)=>{
  if(phase==='readiness')now.mockReturnValue(36_000);
  if(phase==='claim'){
   bufferedDeadline=context.deadline;
   cap.abort();
   now.mockReturnValue(37_500);
   throw error();
  }
 });
 await expect(runBufferedGcJob({...env,INGEST_DIRECT_TURNS_FENCE_DRAIN:'true'},factories(),diagnostics))
  .rejects.toMatchObject({code:'sql_57014'});
 expect(bufferedDeadline).toBe(37_500);
 expect(timeout.mock.calls.map(([ms])=>ms)).toEqual([36_500,8_500]);
 expect(calls.at(-2)).toContain('ingest_direct_turn_fanout_checkpoint');
 expect(calls.at(-1)).toContain('ingest_managed_turn_purge_age');
 expect(diagnostics.directTurnFenceHealthy).toBe(true);
});

test('phase is invocation-owned, finite, ignores hostile error metadata and survives normal cleanup',()=>{
 const first=new BufferedGcDiagnostics(),second=new BufferedGcDiagnostics(),e=error();
 Object.defineProperty(e,'diagnosticPhase',{get(){throw Error('must not inspect error')}});
 first.phase('claim');first.capture(e);first.phase('cleanup');first.capture(e);
 second.phase('readiness');second.capture(e);
 expect(first.failurePhase(e)).toBe('claim');expect(second.failurePhase(e)).toBe('readiness');
 expect(first.failurePhase(new Error())).toBe('unknown');
 const hostile={toString(){throw Error('must not serialize phase')}};
 for(const value of [privateMarker,hostile,null,undefined,123]){
  const d=new BufferedGcDiagnostics();d.phase(value);d.capture(value);expect(d.failurePhase(value)).toBe('unknown');
 }
 const d=new BufferedGcDiagnostics();(d as any).current=privateMarker;(d as any).failures=new Map([[e,privateMarker]]);
 d.capture(e);expect(d.failurePhase(e)).toBe('unknown');
});
test('each fixed ledger RPC retains its exact wrapped code/message and distinct phase',async()=>{
 for(const phase of ['claim','prepare','swap','finish'] as const){
  const d=new BufferedGcDiagnostics(),ledger=sqlBufferedGcLedger({query:async()=>{throw error()}},'a'.repeat(64),d),t=ticket();
  try{
   await (phase==='claim'?ledger.claim(1):phase==='prepare'?ledger.prepare(t,t):phase==='swap'?ledger.swap(t,null):ledger.finish(t,'barrier-version'));
   throw Error('must fail');
  }catch(e){
   expect(e).toBeInstanceOf(BufferedGcError);expect((e as BufferedGcError).code).toBe('sql_57014');
   expect((e as Error).message).toBe('buffer gc refused: sql_57014');d.capture(e);expect(d.failurePhase(e)).toBe(phase);
  }
 }
});
test('job preserves raw role/readiness errors and captures their phase before pool cleanup',async()=>{
 for(const phase of ['role_check','readiness']){
  const d=new BufferedGcDiagnostics(),e=error();let closed=0;queries(phase,e);
  await expect(runBufferedGcJob(env,factories(async()=>{closed++}),d)).rejects.toBe(e);
  expect(e.message).toBe(privateMarker);expect(e.code).toBe('57014');expect(d.failurePhase(e)).toBe(phase);expect(closed).toBe(1);
 }
});
test('job claim timeout propagates with claim phase and the original wrapping',async()=>{
 const d=new BufferedGcDiagnostics();const calls=queries('claim');
 try{await runBufferedGcJob(env,factories(),d);throw Error('must fail')}
 catch(e){expect(e).toMatchObject({code:'sql_57014',message:'buffer gc refused: sql_57014'});expect(d.failurePhase(e)).toBe('claim')}
 expect(calls.filter(s=>s.includes('ingest_buffer_gc_claim'))).toHaveLength(1);
});
test('config/assets/secret/pool/store setup failures do not become readiness or claim failures',async()=>{
 for(const phase of ['config','assets','secret','pool','store_setup'] as const){
  const d=new BufferedGcDiagnostics(),e=error(),f=factories();queries();
  let input:NodeJS.ProcessEnv=env;
  if(phase==='config')input={...env,AWS_REGION:'elsewhere'};
  if(phase==='assets')f.assets=async()=>{throw e};
  if(phase==='secret')f.secret=async()=>{throw e};
  if(phase==='pool')f.pool=()=>{throw e};
  if(phase==='store_setup')f.store=()=>{throw e};
  try{await runBufferedGcJob(input,f,d);throw Error('must fail')}
  catch(caught){expect(d.failurePhase(caught)).toBe(phase);if(phase!=='config')expect(caught).toBe(e)}
 }
});
test('pool-end failure keeps the existing thrown outcome while retaining both bounded phase associations',async()=>{
 const d=new BufferedGcDiagnostics(),primary=error(),cleanup=error();queries('role_check',primary);
 await expect(runBufferedGcJob(env,factories(async()=>{throw cleanup}),d)).rejects.toBe(cleanup);
 expect(d.failurePhase(primary)).toBe('role_check');expect(d.failurePhase(cleanup)).toBe('cleanup');
});
test('collection returns to collect phase after successful swap; object errors are unchanged',async()=>{
 const d=new BufferedGcDiagnostics(),t={...ticket(),phase:'plan' as const,cleanupState:'live' as const},e=error();
 const ledger=sqlBufferedGcLedger({query:async()=>({rows:[{result:{swapped:true}}]})},'a'.repeat(64),d);
 try{await collectBufferedTicket(t,{ledger,diagnostics:d,keyRoot:'96bulls',store:{getObject:async()=>{throw e}} as never,eraser:{} as never});throw Error('must fail')}
 catch(caught){expect(caught).toBe(e);d.capture(caught);expect(d.failurePhase(caught)).toBe('collect')}
});
test('tick still defers known collect errors and fails every claim error; all claims stay one ticket',async()=>{
 const d=new BufferedGcDiagnostics(),limits:number[]=[],t=ticket();
 const ledger={claim:async(n:number)=>{limits.push(n);return[t]},prepare:async()=>'',swap:async()=>true,finish:async()=>true};
 const deps={ledger,diagnostics:d,keyRoot:'96bulls' as const,store:{getObject:async()=>{throw new BufferedGcError('sql_57014')}} as never,eraser:{} as never};
 expect(await bufferedGcTick(deps,2)).toEqual({examined:2,finished:0,deferred:2});expect(limits).toEqual([1,1]);
 const e=new BufferedGcError('sql_57014');ledger.claim=async()=>{throw e};
 await expect(bufferedGcTick(deps,2)).rejects.toBe(e);d.capture(e);expect(d.failurePhase(e)).toBe('claim');
});
async function handlerEnv({buffered=true,direct=false}={}){
 const generation=(await derivedSchemaAssets()).expected.generation;
 for(const [key,value]of Object.entries({...env,INGEST_GC_EXPECT_GENERATION:generation,INGEST_GC_ENABLED:String(buffered),INGEST_DIRECT_TURNS_FENCE_DRAIN:String(direct)})){
  const old=process.env[key];process.env[key]=value;restore.push(()=>{if(old===undefined)delete process.env[key];else process.env[key]=old});
 }
 const s3=new MinioShapedS3('https://synthetic-store.test',env.INGEST_GC_BUCKET,env.AWS_REGION,'ASIA'+'A'.repeat(16));
 const f=spyOn(globalThis,'fetch').mockImplementation(async(input,init)=>{
  const host=new URL(input instanceof Request ? input.url : String(input));
  if(host.hostname==='secretsmanager.us-east-1.amazonaws.com'){
   return new Response(JSON.stringify({SecretString:JSON.stringify({hoopdb_url:url})}));
  }
  if(host.hostname!==`${env.INGEST_GC_BUCKET}.s3.${env.AWS_REGION}.amazonaws.com`)throw Error('network forbidden');
  const headers=new Headers(init?.headers);
  if(init?.method==='PUT'){
   expect(headers.get('x-amz-server-side-encryption')).toBe('aws:kms');
   expect(headers.get('x-amz-server-side-encryption-aws-kms-key-id')).toBe(env.INGEST_GC_KMS_KEY_ARN);
   headers.delete('x-amz-server-side-encryption');
  }
  return s3.fetch(`${s3.origin}/${s3.bucket}${host.pathname}${host.search}`,{...init,headers});
 });restore.push(()=>f.mockRestore());return f;
}
test('actual handler logs only a fixed phase and preserves raw/wrapped terminal messages',async()=>{
 await handlerEnv();const logs:string[]=[];const log=spyOn(console,'log').mockImplementation((s:string)=>{logs.push(s)});restore.push(()=>log.mockRestore());
 for(const phase of ['role_check','readiness','claim']){
  queries(phase);await expect(handler({diagnostics:{phase:privateMarker},overrides:{}})).rejects.toThrow(phase==='claim'?'buffered_gc_sql_57014':'buffered_gc_57014');
  const entry=JSON.parse(logs.at(-1)!);expect(entry).toMatchObject({Healthy:0,failed:1,GcPhase:phase});
  expect(entry._aws.CloudWatchMetrics[0].Dimensions).toEqual([['FunctionName']]);
  expect(logs.at(-1)).not.toContain(privateMarker);expect(logs.at(-1)).not.toContain('SELECT');expect(logs.at(-1)).not.toContain('hoopdb_url');
 }
});
test('successful handler keeps the old return/count shape without a failure phase',async()=>{
 const fetcher=await handlerEnv();queries();const logs:string[]=[];const log=spyOn(console,'log').mockImplementation((s:string)=>logs.push(s));restore.push(()=>log.mockRestore());
 expect(await handler()).toEqual({enabled:true,examined:0,finished:0,deferred:0});
 const entry=JSON.parse(logs.at(-1)!);expect(entry).toMatchObject({Healthy:1,examined:0,finished:0,deferred:0});expect(entry.GcPhase).toBeUndefined();expect(fetcher).toHaveBeenCalledTimes(1);
});
test('actual handler reports Healthy when a G6 drain throws after buffered GC',async()=>{
 await handlerEnv({direct:true});
 const calls=queries('fanout'),logs:string[]=[];
 const log=spyOn(console,'log').mockImplementation((s:string)=>logs.push(s));restore.push(()=>log.mockRestore());
 expect(await handler()).toEqual({enabled:true,examined:0,finished:0,deferred:0,directTurnFences:0,directTurnFenceFailures:1});
 expect(cleanupClaims(calls)).toEqual([...bufferedClaims,'ingest_direct_turn_fanout_claim']);
 const entry=JSON.parse(logs.at(-1)!);
 expect(entry).toMatchObject({Healthy:1,DirectTurnFenceHealthy:0,DirectTurnFenceHandoffAgeSeconds:321,DirectTurnManagedPurgeAgeSeconds:420,directTurnFenceFailures:1});
 expect(entry._aws.CloudWatchMetrics[0].Metrics).toContainEqual({Name:'DirectTurnFenceHealthy',Unit:'Count'});
 expect(entry._aws.CloudWatchMetrics[0].Metrics).toContainEqual({Name:'DirectTurnFenceHandoffAgeSeconds',Unit:'Seconds'});
 expect(entry._aws.CloudWatchMetrics[0].Metrics).toContainEqual({Name:'DirectTurnManagedPurgeAgeSeconds',Unit:'Seconds'});
 expect(logs.at(-1)).not.toContain(privateMarker);
});
test('a buffered claim error still allows the G6 drain to checkpoint',async()=>{
 await handlerEnv({direct:true});
 const calls=queries('claim'),logs:string[]=[];
 const log=spyOn(console,'log').mockImplementation((s:string)=>logs.push(s));restore.push(()=>log.mockRestore());
 await expect(handler()).rejects.toThrow('buffered_gc_sql_57014');
 expect(cleanupClaims(calls)).toEqual(['ingest_buffer_gc_claim','ingest_direct_turn_fanout_claim']);
 expect(calls.at(-2)).toContain('ingest_direct_turn_fanout_checkpoint');
 expect(calls.at(-1)).toContain('ingest_managed_turn_purge_age');
 expect(JSON.parse(logs.at(-1)!)).toMatchObject({Healthy:0,DirectTurnFenceHealthy:1,failed:1,GcPhase:'claim'});
});
test('failed purge telemetry is omitted and leaves both cleanup lanes healthy',async()=>{
 await handlerEnv({direct:true});
 const calls=queries('purge_age'),logs:string[]=[];
 const log=spyOn(console,'log').mockImplementation((s:string)=>logs.push(s));restore.push(()=>log.mockRestore());
 expect(await handler()).toMatchObject({enabled:true,directTurnFenceFailures:0});
 expect(calls.at(-2)).toContain('ingest_direct_turn_fanout_checkpoint');
 const entry=JSON.parse(logs.at(-1)!);
 expect(entry).toMatchObject({Healthy:1,DirectTurnFenceHealthy:1,DirectTurnFenceHandoffAgeSeconds:321});
 expect(entry.DirectTurnManagedPurgeAgeSeconds).toBeUndefined();
 expect(entry._aws.CloudWatchMetrics[0].Metrics).not.toContainEqual({Name:'DirectTurnManagedPurgeAgeSeconds',Unit:'Seconds'});
});
test('drain-only handler reports unhealthy when its only cleanup step throws',async()=>{
 await handlerEnv({buffered:false,direct:true});
 const calls=queries('fanout'),logs:string[]=[];
 const log=spyOn(console,'log').mockImplementation((s:string)=>logs.push(s));restore.push(()=>log.mockRestore());
 expect(await handler()).toMatchObject({enabled:true,directTurnFenceFailures:1});
 expect(cleanupClaims(calls)).toEqual(['ingest_direct_turn_fanout_claim']);
 expect(JSON.parse(logs.at(-1)!)).toMatchObject({Healthy:0,DirectTurnFenceHealthy:0});
});
test('default-off handler does not accept invocation phase/factory controls or emit telemetry',async()=>{
 const old=process.env.INGEST_GC_ENABLED;delete process.env.INGEST_GC_ENABLED;restore.push(()=>{if(old!==undefined)process.env.INGEST_GC_ENABLED=old});
 const log=spyOn(console,'log').mockImplementation(()=>{throw Error('must not log')});restore.push(()=>log.mockRestore());
 expect(await handler({env:{INGEST_GC_ENABLED:'true'},phase:privateMarker,factories:{}})).toEqual({enabled:false});expect(log).not.toHaveBeenCalled();
});
