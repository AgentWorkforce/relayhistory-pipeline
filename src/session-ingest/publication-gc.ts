/** Erase WHOLE retired upload generations, never objects shared by a live image. */
import type{SemanticBoundedSql}from'../search-features/semantic-copy-postgres.ts';
import type{ObjectStore}from'../../packages/object-store/src/index.ts';
import type{PreservedVersionEraser}from'../migration/neon-s3-erasure/eraser.ts';
import{ensureExactRedactionBarrier}from'../shared/redaction-barrier.ts';
import{parseSessionKey}from'../shared/vendor.ts';
import{parseUploadGenerationPrefix}from'../../packages/object-store/src/layout.ts';
import{boundedPublicationStore}from'./publication-store.ts';
import type{PublicationTarget}from'./publication-protocol.ts';
import{publicationStoreOrigin}from'./publication-origin.ts';
import{publicationOriginRpcCaller}from'./publication-rpc.ts';
export interface PublicationGcTicket{key:string;sha256:string;bytes:number;kind:'raw'|'manifest'|'derived';uploadGeneration:string;
 leaseToken:string;rowVersion:string;schemaGeneration:string;bucket:string;region:string;keyRoot:string;provider?:'s3'|'gcs';originSha256?:string}
const uuid=(s:unknown)=>typeof s==='string'&&/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(s);
const no=():never=>{throw Object.assign(Error('publication_gc_invalid'),{code:'publication_gc_invalid'});};
function assertTicket(t:PublicationGcTicket,target:PublicationTarget){
 const origin=publicationStoreOrigin(target);
 if(!t||typeof t.key!=='string'||!uuid(t.uploadGeneration)||!uuid(t.leaseToken)||!/^[1-9][0-9]*$/.test(t.rowVersion)||
  !/^[a-f0-9]{64}$/.test(t.sha256)||!Number.isSafeInteger(t.bytes)||t.bytes<1||t.bytes>16777216||
  !['raw','manifest','derived'].includes(t.kind)||t.schemaGeneration!==target.generation||t.bucket!==target.bucket||t.region!==target.region||t.keyRoot!==target.keyRoot
  ||(origin!==undefined&&(t.provider!==origin.provider||t.originSha256!==origin.sha256)))no();
 const loc=parseSessionKey(t.key),prefix=loc&&parseUploadGenerationPrefix(loc.prefix??'');
 if(!prefix||prefix.generation!==t.uploadGeneration||!prefix.base.startsWith(target.keyRoot+'/')||
  prefix.base.slice(target.keyRoot.length+1).includes('/')||!prefix.base.slice(target.keyRoot.length+1))no();
}
export interface PublicationGcLedger{claim(limit:number,signal:AbortSignal):Promise<PublicationGcTicket[]>;finish(t:PublicationGcTicket,version:string,signal:AbortSignal):Promise<boolean>}
const ledgerTargets=new WeakMap<PublicationGcLedger,Readonly<PublicationTarget>>();
export function publicationGcLedger(db:SemanticBoundedSql,configuredTarget:PublicationTarget):PublicationGcLedger{
 const target:PublicationTarget=Object.freeze({...configuredTarget});
 // The durable GC protocol has no physical Azure namespace in its claim/finish binding.
 // Keep direct callers fail-closed as well as the portable process entrypoint.
 if(target.provider==='azure')throw Object.assign(Error('publication_azure_gc_unqualified'),{code:'publication_azure_gc_unqualified'});
 if(!/^[a-f0-9]{64}$/.test(target.generation))no();
 if(!publicationStoreOrigin(target))throw Object.assign(Error('publication_gc_origin_required'),{code:'publication_gc_origin_required'});
 const originCall=publicationOriginRpcCaller(db,target);
 const call=async(fn:string,p:unknown,signal:AbortSignal)=>{
  if(fn!=='claim'&&fn!=='finish')no();
  return originCall(fn==='claim'?'gc_claim':'gc_finish',p as Record<string,unknown>,signal);
 };
 const ledger:PublicationGcLedger={async claim(limit,signal){
  if(!Number.isInteger(limit)||limit<1||limit>100)no();
  const r=await call('claim',{limit,generation:target.generation,bucket:target.bucket,region:target.region,keyRoot:target.keyRoot},signal);
  if(!Array.isArray(r.tickets)||r.tickets.length>limit)no();r.tickets.forEach((t:PublicationGcTicket)=>assertTicket(t,target));return r.tickets;
 },async finish(t,barrierVersionId,signal){assertTicket(t,target);
  const r=await call('finish',{generation:target.generation,key:t.key,leaseToken:t.leaseToken,rowVersion:t.rowVersion,barrierVersionId,
   bucket:target.bucket,region:target.region,keyRoot:target.keyRoot},signal);
  if(typeof r.finished!=='boolean')no();return r.finished;
 }};
 ledgerTargets.set(ledger,target);return Object.freeze(ledger);
}
export async function collectPublicationObject(t:PublicationGcTicket,deps:{ledger:PublicationGcLedger;target:PublicationTarget;store:ObjectStore;eraser:PreservedVersionEraser},signal:AbortSignal):Promise<boolean>{
 const bound=ledgerTargets.get(deps.ledger);
 if(bound&&(deps.target.provider!==bound.provider||deps.target.bucket!==bound.bucket||deps.target.region!==bound.region
  ||deps.target.keyRoot!==bound.keyRoot||deps.target.generation!==bound.generation||publicationStoreOrigin(deps.target)?.sha256!==bound.origin?.sha256))no();
 assertTicket(t,bound??deps.target);signal.throwIfAborted();
 const marker=new TextEncoder().encode(JSON.stringify({v:1,kind:'upload-generation-redaction',generation:t.uploadGeneration,original_sha256:t.sha256}));
 const store=boundedPublicationStore(deps.store,signal);
 const version=await ensureExactRedactionBarrier(store,{key:t.key,sha256:t.sha256,bytes:t.bytes,marker});
 signal.throwIfAborted();
 // The caller's eraser MUST apply the same request deadline; the persistent
 // marker keeps late create-only PUTs blocked across a crash at this boundary.
 await deps.eraser.eraseObjectExcept(t.key,version);signal.throwIfAborted();
 return deps.ledger.finish(t,version,signal);
}
