/** Synthetic positive storage/SQL ports for the actual service-entrypoint integration. */
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {createHash} from 'node:crypto';
import {zstdCompressSync} from 'node:zlib';
import {computeContentSha256,parseManifest} from '../../../packages/object-store/src/manifest.ts';
import {rawChunkKey} from '../../../packages/object-store/src/layout.ts';
import {masterKeyring,parseMasterKeys} from '../keyring.ts';
import {lockerStorageNamespace} from '../locker.ts';
import {readSummaryObject} from '../../bob-costas/summary-objects.ts';
const hash=(x:Uint8Array|string)=>createHash('sha256').update(x).digest('hex');
export async function positiveBackend(){
 const {manifest:m}=JSON.parse(readFileSync(new URL('../../../packages/object-store/test/fixtures/rust-manifest-v1-scrubbed.json',import.meta.url),'utf8'));const now=new Date().toISOString();const marker='NODE-SAS-POSITIVE-PROCESSING';
 const raw=Buffer.from(JSON.stringify({type:'user',timestamp:now,message:{role:'user',content:marker}})+'\n');const compressed=zstdCompressSync(raw),c={seq:0,epoch:0,start_offset:0,bytes:raw.length,stored_bytes:compressed.length,sha256:hash(raw),sha256_8:hash(raw).slice(0,8),stored_sha256:hash(compressed),raw_sha256:hash(raw),stored_raw_bytes:raw.length,compression:'zstd',records:1,first_ts:now,last_ts:now};
 m.raw={...m.raw,chunks:[c],chunk_count:1,next_offset:raw.length,raw_bytes:raw.length,stored_bytes:compressed.length,content_sha256:await computeContentSha256([c]),updated_at:now};m.updated_at=now;
 const loc={prefix:'96bulls/org',workspaceId:m.session.workspace_id,machineId:m.session.machine_id,harness:m.session.harness,sessionId:m.session.session_id,startDate:m.session.started_at.slice(0,10)};const key=`96bulls/org/v1/ws=${loc.workspaceId}/m=${loc.machineId}/h=${loc.harness}/d=${loc.startDate.replaceAll('-','/')}/s=${loc.sessionId}/manifest.json`;await parseManifest(JSON.stringify(m),key as never);
 const objects=new Map<string,{body:Uint8Array;headers:Headers}>();const meta=(body:Uint8Array)=>new Headers({'content-length':String(body.length),etag:'"synthetic-etag"','last-modified':now});objects.set(key,{body:Buffer.from(JSON.stringify(m)),headers:meta(Buffer.from(JSON.stringify(m)))});objects.set(String(rawChunkKey(loc,0,0,c.sha256_8,'jsonl')),{body:compressed,headers:meta(compressed)});
 const summaryRows=new Map<string,any>(),verdictRows=new Map<string,any>(),indexRows=new Map<string,any>(),queueRows:any[]=[],directoryRows:any[]=[];let summaryPuts=0,verdictWrites=0,indexWrites=0;
 const query=async(text:string,params:any[]=[])=>{
  if(text.includes('sessions.session_publication_lock('))return{rows:[{result:{managed:false,current:true,generation:null,revision:String(m.revision)}}]};
  if(text.includes('sessions.upsert_session_index_azure(')){assert.equal(params.length,2);assert.equal(params[1],lockerStorageNamespace()!.storageNamespaceSha256);const row=JSON.parse(params[0])[0];assert.equal(row.storage_provider,'azure');assert.equal(row.bucket,'sessions');assert.equal(row.manifest_key,key);assert.equal(row.content_sha256,'\\x'+m.raw.content_sha256);indexRows.set(JSON.stringify([row.org_id,row.workspace_id,row.harness,row.session_id,row.machine_id]),row);indexWrites++;return{rows:[{applied:true,revision:String(m.revision)}]};}
  if(text.includes('SELECT sessions.set_session_state(')){assert.deepEqual(params.slice(0,5),['org',loc.workspaceId,loc.harness,loc.sessionId,loc.machineId]);assert.equal(params[5],'active');return{rows:[{set_session_state:true}]};}
  if(text.includes('INSERT INTO sessions.session_verdicts')){assert.equal(params[8],'active');assert.equal(params[9],'recent_activity');verdictRows.set(JSON.stringify([...params.slice(0,5),params[6],params[7]]),params);verdictWrites++;return{rows:[]};}
  // 96bulls 0007: Bob writes pointers through sessions.summary_publish_v1 and checks the erase fence first.
  if(text.includes('sessions.summary_write_fenced_v1('))return{rows:[{fenced:false}]};
  if(text.includes('sessions.summary_publish_v1(')){const p=JSON.parse(params[0]);assert.equal(p.status,'ready');assert.ok(p.objectKey?.endsWith(`/summary/${p.kind}.json.enc`));summaryRows.set(p.kind,{kind:p.kind,revision:String(p.revision),content_sha256:p.contentSha256,status:p.status,object_key:p.objectKey,object_sha256:p.objectSha256,key_id:p.keyId});return{rows:[{summary_publish_v1:true}]};}
  if(text.includes('INSERT INTO sessions.session_summaries')){assert.equal(params[10],'ready');assert.ok(params[11]?.endsWith(`/summary/${params[5]}.json.enc`));const row={kind:params[5],revision:String(params[8]),content_sha256:params[9],status:params[10],object_key:params[11],object_sha256:params[12],key_id:params[13]};summaryRows.set(params[5],row);return{rows:[]};}
  if(text.includes('FROM sessions.session_summaries')&&params.length===6){const row=summaryRows.get(params[5]);return{rows:row?[row]:[]};}
  if(text.includes('INSERT INTO sessions.pipeline_jobs')){queueRows.push(params);return{rows:[]};}
  if(text.includes('SET short_summary = $5')){assert.ok(String(params[4]).includes(marker));assert.equal(params[7],'bob-costas/extractive/v1');directoryRows.push(params);return{rows:[{written:true}]};}
  return{rows:[]};
 };
 const fetcher=async(u:URL,init:RequestInit={})=>{const k=decodeURIComponent(u.pathname.slice('/sessions/'.length));if(init.method==='PUT'){assert.match(k,/\/summary\/(short|long)\.json\.enc$/);const b=new Uint8Array(await new Response(init.body).arrayBuffer());assert.ok(!Buffer.from(b).toString().includes(marker));const headers=new Headers(init.headers);headers.set('content-length',String(b.length));headers.set('etag','"stored-summary"');objects.set(k,{body:b,headers});summaryPuts++;return new Response(null,{status:201,headers});}const obj=objects.get(k);return obj?new Response(init.method==='HEAD'?null:obj.body,{status:200,headers:obj.headers}):new Response(null,{status:404});};
 const pointer={traceId:m.trace_id,workspaceId:loc.workspaceId,machineId:loc.machineId,harness:loc.harness,sessionId:loc.sessionId,manifestKey:key,provider:'azure',bucket:'sessions'};
 return{key,pointer,query,fetcher,async verify(service:string,store:any){
  if(service==='bob-costas'){assert.equal(summaryRows.size,2);assert.equal(summaryPuts,2);assert.ok(directoryRows.length>=1);const keyring=await masterKeyring(parseMasterKeys('k1:'+'a'.repeat(64)));for(const kind of ['short','long']){const row=summaryRows.get(kind);const opened=await readSummaryObject({store,keyring,ids:{orgId:'org',workspaceId:loc.workspaceId},key:row.object_key,sha256:row.object_sha256,kind:kind as never,revision:m.revision});assert.equal(opened?.status,'ready');assert.ok(opened?.summary?.includes(marker));}}
  if(service==='referee'){assert.equal(verdictRows.size,1);assert.equal(verdictWrites,2);assert.equal([...verdictRows.values()][0][7],m.revision);}
  if(service==='hoopdb'){assert.equal(indexRows.size,1);assert.equal(indexWrites,2);assert.ok(queueRows.length>=7);}
  return{positiveManifestValidated:true,summaryCiphertextPuts:summaryPuts,summarySqlPointers:summaryRows.size,refereeSqlVerdicts:verdictRows.size,refereeSqlWrites:verdictWrites,azurePointerUpserts:indexWrites,persistedAzurePointers:indexRows.size,queueWrites:queueRows.length,syntheticSqlOnly:true};
 }};
}
