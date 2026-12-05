/** The background publisher calls only reviewed ingest RPCs, as the ingest role.
 * Its pool/transport owns cancellation and SET LOCAL deadlines, never role settings.
 * Reuses the exact bounded PostgreSQL executor from191 recovery73c50a7.
 */
import {parseReceiptSeatSnapshot,acceptedReceiptSeat}from "./publication-seats.ts";
import {assertBufferedSpec}from "./buffered-gc.ts";
import type {SemanticBoundedSql} from "../search-features/semantic-copy-postgres.ts";
import type {PublicationRpc,PublicationTarget,PublicationTicket} from "./publication-protocol.ts";
import {publicationStoreOrigin} from "./publication-origin.ts";
const UUID=/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const HEX=/^[a-f0-9]{64}$/;
const bad=()=>Object.assign(Error("publication_rpc_invalid"),{code:"publication_rpc_invalid"});
/** Validate a ticket returned by an atomic authority/claim wrapper with the
 * exact same trust checks used by the ordinary publication claim RPC. */
export function parsePublicationTicket(v:any,target:PublicationTarget):PublicationTicket{
 if(!v||v.schemaGeneration!==target.generation||!UUID.test(v.attemptToken)||!UUID.test(v.leaseToken)||!UUID.test(v.claimToken)||!UUID.test(v.stageToken)||
  !Number.isFinite(Date.parse(v.leaseUntil))||!v.tenant||typeof v.tenant.orgId!=="string"||typeof v.tenant.workspaceId!=="string"||typeof v.tenant.userId!=="string"||
  !v.stage||!HEX.test(v.stage.sha256)||!Number.isSafeInteger(v.stage.bytes)||v.stage.bytes<1||v.stage.bytes>16*1024*1024||
  typeof v.stage.key!=="string"||!Array.isArray(v.stage.groupOrdinals)||v.stage.groupOrdinals.length>500||
  !Array.isArray(v.records)||v.records.length>500||!Array.isArray(v.acceptedOrdinals)||!Array.isArray(v.heads)||v.heads.length>500)throw bad();
 assertBufferedSpec(v.stage);
 if(!v.stage.key.startsWith(target.keyRoot+"/"+v.tenant.orgId+"/buffered-batches/"))throw bad();
 const ords=new Set(v.records.map((r:any)=>r.ord));
 if(ords.size!==v.records.length||v.acceptedOrdinals.some((i:any)=>!Number.isInteger(i)||!ords.has(i)))throw bad();
 let previous=-1;
 for(const i of v.acceptedOrdinals){if(i<=previous)throw bad();previous=i;}
 for(const h of v.heads){
  if(!UUID.test(h.generation)||typeof h.prefix!=="string"||h.prefix!==target.keyRoot+"/"+v.tenant.orgId+"/upload-generations/g="+h.generation||
   !Number.isInteger(h.groupIndex)||h.groupIndex<0||h.groupIndex>=v.stage.groupOrdinals.length||!Array.isArray(h.ordinals)||!h.ordinals.length||
   h.ordinals.some((i:any)=>!v.acceptedOrdinals.includes(i))||typeof h.revision!=="string"||!/^[1-9][0-9]*$/.test(h.revision)||
   !Number.isSafeInteger(Number(h.revision))||
   (h.acquisitionEpoch!==undefined&&(typeof h.acquisitionEpoch!=="string"||!/^[1-9][0-9]{0,18}$/.test(h.acquisitionEpoch))))throw bad();
 }
 let receiptSeats;
 try{
  receiptSeats=parseReceiptSeatSnapshot(v.receiptSeats,v.records,v.stage);
  for(const h of v.heads)for(const ord of h.ordinals)acceptedReceiptSeat(receiptSeats,ord,{resetEpoch:h.resetEpoch,fenceEpoch:h.fenceEpoch});
 }catch{throw bad();}
 const covered=v.heads.flatMap((h:any)=>h.ordinals).sort((a:number,b:number)=>a-b);
 if(JSON.stringify(covered)!==JSON.stringify(v.acceptedOrdinals))throw bad();
 return {...v,receiptSeats};
}
type CallOptions = {now?:()=>number;queryTimeoutMs?:number};
/** Fixed function suffixes only. Callers bind every payload as a JSON parameter. */
const functions = ["candidates","defer","claim","heartbeat","prepare","register_objects","publish","abandon",
 "scoped_candidates_v1","scoped_claim_v1","scoped_heartbeat_v1","scoped_prepare_v1","scoped_register_objects_v1","scoped_abandon_v1","scoped_publish_v1"] as const;
type PublicationFunction = typeof functions[number];
export function publicationRpcCaller(db:SemanticBoundedSql,generation:string,options:CallOptions={}){
 const now=options.now??Date.now,timeout=options.queryTimeoutMs??15000;
 if(!Number.isSafeInteger(timeout)||timeout<1||timeout>60000)throw bad();
 return async(fn:PublicationFunction,p:Record<string,unknown>,signal:AbortSignal)=>{
  if(!functions.includes(fn))throw bad();
  signal.throwIfAborted();
  const r=await db.queryBounded<{result:unknown}>("SELECT sessions.ingest_publication_"+fn+"($1::jsonb) AS result",
   [JSON.stringify({...p,generation})],{signal,deadline:now()+timeout,now});
  if(r.rows.length!==1||!r.rows[0]?.result||typeof r.rows[0].result!=="object")throw bad();
  return r.rows[0].result as any;
 };
}

const originFunctions=["claim","prepare","register_objects","gc_claim","gc_finish"]as const;
/** Independent configured-origin arguments never travel inside caller image/event JSON. */
export function publicationOriginRpcCaller(db:SemanticBoundedSql,target:PublicationTarget,options:CallOptions={}){
 const origin=publicationStoreOrigin(target),generation=target.generation,now=options.now??Date.now,timeout=options.queryTimeoutMs??15000;
 const bucket=target.bucket,region=target.region,keyRoot=target.keyRoot;
 if(!origin||!HEX.test(generation)||!Number.isSafeInteger(timeout)||timeout<1||timeout>60000)throw bad();
 return async(fn:typeof originFunctions[number],p:Record<string,unknown>,signal:AbortSignal)=>{
  if(!originFunctions.includes(fn))throw bad();signal.throwIfAborted();
  if((fn==='claim'||fn==='gc_claim'||fn==='gc_finish')&&(p.bucket!==bucket||p.region!==region||p.keyRoot!==keyRoot))throw bad();
  const r=await db.queryBounded<{result:unknown}>("SELECT sessions.ingest_publication_"+fn+"_origin($1::jsonb,$2,$3) AS result",
   [JSON.stringify({...p,generation}),origin.provider,origin.sha256],{signal,deadline:now()+timeout,now});
  if(r.rows.length!==1||!r.rows[0]?.result||typeof r.rows[0].result!=="object")throw bad();return r.rows[0].result as any;
 };
}

/** sessions.ingest_publication_prepare_azure(p, namespace): the one publication RPC with a second bound argument. */
function publicationPrepareAzureCaller(db:SemanticBoundedSql,generation:string,options:CallOptions={}){
 const now=options.now??Date.now,timeout=options.queryTimeoutMs??15000;
 return async(p:Record<string,unknown>,namespace:string,signal:AbortSignal)=>{
  if(!HEX.test(namespace))throw bad();
  signal.throwIfAborted();
  const r=await db.queryBounded<{result:unknown}>("SELECT sessions.ingest_publication_prepare_azure($1::jsonb,$2) AS result",
   [JSON.stringify({...p,generation}),namespace],{signal,deadline:now()+timeout,now});
  if(r.rows.length!==1||!r.rows[0]?.result||typeof r.rows[0].result!=="object")throw bad();
  return r.rows[0].result as any;
 };
}

export function publicationRpc(db:SemanticBoundedSql,configuredTarget:PublicationTarget,options:{now?:()=>number;queryTimeoutMs?:number}={}):PublicationRpc{
 const target:PublicationTarget=Object.freeze({...configuredTarget});
 if(!HEX.test(target.generation)||(target.provider!=="s3"&&target.provider!=="gcs"&&target.provider!=="azure")||!target.bucket||!target.region||!target.keyRoot)throw bad();
 // Azure: the configured store's namespace is required and travels only as prepare_azure's separate argument (174328).
 const namespace=target.storageNamespaceSha256;
 if(target.provider==="azure"?typeof namespace!=="string"||!HEX.test(namespace):namespace!==undefined)throw bad();
 const call=publicationRpcCaller(db,target.generation,options);
 const origin=publicationStoreOrigin(target),originCall=origin?publicationOriginRpcCaller(db,target,options):undefined;
 const prepareAzure=publicationPrepareAzureCaller(db,target.generation,options);
 const attempt=(t:PublicationTicket)=>{if(t.schemaGeneration!==target.generation)throw bad();return {attemptToken:t.attemptToken,leaseToken:t.leaseToken};};
 return {
  async candidates(limit,signal){const r=await call("candidates",{limit,keyRoot:target.keyRoot,bucket:target.bucket,region:target.region},signal);if(!Array.isArray(r.stageTokens)||r.stageTokens.some((x:any)=>typeof x!=="string"||!UUID.test(x)))throw bad();return r.stageTokens;},
  async defer(stageToken,code,signal){const r=await call("defer",{stageToken,code},signal);if(typeof r.deferred!=="boolean")throw bad();},
  async claim(stageToken,signal){return parsePublicationTicket(await(originCall??call)("claim",{stageToken,keyRoot:target.keyRoot,bucket:target.bucket,region:target.region},signal),target);},
  async heartbeat(t,signal){const r=await call("heartbeat",attempt(t),signal);if(typeof r.leaseUntil!=="string"||!Number.isFinite(Date.parse(r.leaseUntil)))throw bad();t.leaseUntil=r.leaseUntil;},
  async prepare(t,images,signal){const r=originCall?await originCall("prepare",{...attempt(t),images},signal):namespace!==undefined?await prepareAzure({...attempt(t),images},namespace,signal):await call("prepare",{...attempt(t),images},signal);if(r.prepared!==true)throw bad();},
  async register(t,objects,signal){if((await(originCall??call)("register_objects",{...attempt(t),objects},signal)).registered!==true)throw bad();},
  async publish(t,messages,signal){const r=await call("publish",{...attempt(t),messages},signal);if(r.published!==true||typeof r.replay!=="boolean"||!Number.isInteger(r.images))throw bad();return r;},
  async abandon(t,signal){if(typeof(await call("abandon",attempt(t),signal)).abandoned!=="boolean")throw bad();}
 };
}
