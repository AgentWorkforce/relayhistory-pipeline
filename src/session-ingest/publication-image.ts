/** Bounded immutable image construction. Reuses the writer's manifest/chunk codec
 * and the reader's admitted source identity; it does not implement another fold.
 */
import type { BoundRawChunkSealer } from "../../packages/pipeline/src/lib/pipeline/engine-raw-chunks.ts";
import {createHash} from "node:crypto";
import {
 objectKey,parseManifest,parseSessionKey,rawChunkKey,computeContentSha256,publicationManifestKey,isObjectStoreError,
 META_CONTENT_SHA256,uploadGenerationPrefix,type ObjectStore,type PutOpts,type PutAck,type ManifestV1,type ObjectVersion,
} from "../../packages/object-store/src/index.ts";
import {sealRawChunk} from "../../packages/pipeline/src/lib/scrub-engine/index.ts";
import {readCapped,buildObjectLandedMessage,normalizeEtag} from "../../packages/pipeline/src/lib/pipeline/adapter.ts";
import {canonicalManifestIdentity,manifestUserId} from "../shared/manifest-identity.ts";
import {nextManifest,lineTimeMs,admittedIdentity,LIVE_OWNER,derivedUuidV7,liveLine,liveMachineId} from "./writer.ts";
import {acceptedReceiptSeat,injectReceiptSeat}from "./publication-seats.ts";
import {fitForScrub,fitLine} from "./oversize.ts";
import type {PublicationHead,PublicationTicket,PublicationRpc,PublicationImageSpec,PublicationObjectSpec,PublicationTarget} from "./publication-protocol.ts";
import type {DecodedBufferedStage} from "./staging.ts";
import { publicationStoreOrigin } from "./publication-origin.ts";
import { directTurnRevisionProof, TURN_KIND, TURN_ORIGIN_ID } from "./turns.ts";
import type { PreparedDeliveryRecord } from "./vendor/delivery/prepare.ts";
import type { LedgerTenant } from "./ledger.ts";
import { layoutComponent } from "../shared/layout-component.ts";
const MAX_CHUNK=16*1024*1024,MAX_MANIFEST=16*1024*1024;
const bytesSha=(bytes:Uint8Array)=>createHash("sha256").update(bytes).digest("hex");
const enc=new TextEncoder(),dec=new TextDecoder();
const refused=(code:string)=>Object.assign(Error(code),{code});
/** The stamped provider must be one the read API can select; anything else would publish an unreadable row. */
const PUBLISHABLE_PROVIDERS:ReadonlySet<string>=new Set(["s3","gcs","azure"]);
const assertTargetProvider=(target:PublicationTarget)=>{if(!PUBLISHABLE_PROVIDERS.has(target.provider))throw refused("publication_target_provider_invalid");};
const rawDigest=(value:unknown)=>typeof value==="string"?value.replace(/^\\x/,""):"";
export interface PreparedPublicationImage {
 spec:PublicationImageSpec;manifest:ManifestV1;body:Uint8Array;head:PublicationHead;
 newChunk:{spec:PublicationObjectSpec;body:Uint8Array;options?:PutOpts};
 baseCopies:{spec:PublicationObjectSpec;sourceKey:string}[];
}
async function bounded(store:ObjectStore,key:string,bytes:number,signal:AbortSignal):Promise<Uint8Array>{
 signal.throwIfAborted();
 const result=await readCapped((await store.getObject(objectKey(key))).body,bytes);
 signal.throwIfAborted();
 if(result===null||result.byteLength!==bytes)throw refused("publication_object_bytes_mismatch");
 return result;
}
/** All registered generation objects, including retries, use create-only writes.
 * A persistent redaction barrier is never accepted as the original object.
 */
export async function putPublicationObject(store:ObjectStore,spec:Pick<PublicationObjectSpec,"key"|"sha256"|"bytes">,body:Uint8Array,signal:AbortSignal,options?:PutOpts):Promise<PutAck>{
 signal.throwIfAborted();
 if(body.byteLength!==spec.bytes||bytesSha(body)!==spec.sha256)throw refused("publication_object_proof_mismatch");
 try{
  const ack=await store.put(objectKey(spec.key),body,{...options,ifMatch:undefined,ifNoneMatch:true,contentSha256:spec.sha256});
  signal.throwIfAborted();
  if(ack.size!==spec.bytes||ack.contentSha256!==spec.sha256)throw refused("publication_put_ack_mismatch");
  return ack;
 }catch(error){
  signal.throwIfAborted();
  if(!isObjectStoreError(error,"already_exists")&&!isObjectStoreError(error,"precondition_failed"))throw error;
  const object=await store.getObject(objectKey(spec.key));
  const existing=await readCapped(object.body,spec.bytes);
  signal.throwIfAborted();
  if(!existing||existing.byteLength!==spec.bytes||bytesSha(existing)!==spec.sha256)throw refused("publication_existing_object_mismatch");
  return {key:objectKey(spec.key),version:object.meta.version,contentSha256:spec.sha256,size:spec.bytes,created:false};
 }
}
type ImageTicket = Pick<PublicationTicket, "tenant" | "attemptToken" | "claimToken" | "batchDigest">;
interface ManagedBase {
  generation: string;
  originSha256: string;
}

async function readPrevious(ticket:ImageTicket,head:PublicationHead,target:PublicationTarget,store:ObjectStore,signal:AbortSignal,managedBase?: ManagedBase){
 const key=head.previousKey??(typeof head.basePointer?.manifest_key==="string"?head.basePointer.manifest_key:null);
 if(!key)return null;
 signal.throwIfAborted();
 let object;
 try{object=await store.getObject(objectKey(key));}catch(error){
  if(isObjectStoreError(error,"not_found"))throw refused("publication_previous_manifest_missing");
  throw error;
 }
 const bytes=await readCapped(object.body,MAX_MANIFEST);
 signal.throwIfAborted();
 if(!bytes)throw refused("publication_previous_manifest_limit");
 const manifest=await parseManifest(dec.decode(bytes),key),identity=canonicalManifestIdentity(manifest),at=parseSessionKey(key);
 if(!at||manifest.raw.owner!==LIVE_OWNER||manifest.raw.format!=="ndjson"||!manifest.raw.scrub||
  manifest.session.workspace_id!==head.physicalWorkspace||manifest.session.harness!==head.physicalSource||
  manifest.session.session_id!==head.physicalSession||manifest.session.machine_id!==head.machineId||
  identity.sessionId!==head.sessionId||manifestUserId(manifest)!==ticket.tenant.userId||
  manifest.extensions?.["client.relayhistory_export"]!==undefined)
  throw refused("publication_previous_identity_mismatch");
 if(head.previousKey){
  if(at.prefix!==head.prefix||manifest.raw.content_sha256!==head.previousRawSha256||String(manifest.revision)!==String(BigInt(head.revision)-1n))
   throw refused("publication_previous_snapshot_mismatch");
 }else{
  const base=head.basePointer!;
  const root=target.keyRoot+"/"+ticket.tenant.orgId;
  const basePrefix=managedBase?uploadGenerationPrefix(root,managedBase.generation):root;
  if(at.prefix!==basePrefix||base.storage_provider!==target.provider||base.bucket!==target.bucket||
   manifest.raw.content_sha256!==rawDigest(base.content_sha256)||String(manifest.revision)!==String(base.revision)||base.deleted_at!==null)
   throw refused("publication_legacy_base_mismatch");
  if(managedBase){
   const etag=normalizeEtag(object.meta.version.eTag);
   if(!etag||typeof base.manifest_etag!=="string"||etag!==base.manifest_etag||
    String(manifest.revision)!==String(BigInt(head.revision)-1n))
    throw refused("publication_previous_snapshot_mismatch");
  }
 }
 return {key,manifest,etag:object.meta.version};
}
export async function preparePublicationImage(
 ticket:PublicationTicket,head:PublicationHead,decoded:DecodedBufferedStage,target:PublicationTarget,store:ObjectStore,signal:AbortSignal,
 now:()=>Date=()=>new Date(),
 rawChunkSealer?:BoundRawChunkSealer,
):Promise<PreparedPublicationImage>{
 signal.throwIfAborted();
 assertTargetProvider(target);
 const header=decoded.header,group=decoded.groups[head.groupIndex],ordinals=decoded.spec.groupOrdinals[head.groupIndex];
 if(header.org_id!==ticket.tenant.orgId||header.workspace_id!==ticket.tenant.workspaceId||header.user_id!==ticket.tenant.userId||
  header.origin_id!==ticket.originId||header.claim_token!==ticket.claimToken||header.batch_digest!==ticket.batchDigest||
  !group||group.source!==head.source||group.sessionId!==head.sessionId||!ordinals)throw refused("publication_stage_identity_mismatch");
 const selected=new Set(head.ordinals),lines=group.lines.flatMap((line,i)=>{
  const ord=ordinals[i]!;if(!selected.has(ord))return [];
  const slot=acceptedReceiptSeat(ticket.receiptSeats,ord,{resetEpoch:head.resetEpoch,fenceEpoch:head.fenceEpoch});
  return [injectReceiptSeat(fitLine(line),slot,ticket.originId)];
 });
 if(lines.length!==head.ordinals.length)throw refused("publication_stage_ordinals_mismatch");
 return buildPublicationImage(ticket,head,lines,new Date(header.received_at),target,store,signal,now,rawChunkSealer);
}

interface DirectTurnsImageInput {
  tenant: LedgerTenant;
  batchDigest: string;
  claimToken: string;
  records: PreparedDeliveryRecord[];
  receivedAt: Date;
  /** The already-published base captured under the SQL publication fence. */
  managedBase?: ManagedBase;
}

/** Build a separately collectable candidate from the exact current managed image. */
export async function prepareDirectTurnsImage(
  batch: DirectTurnsImageInput,
  head: PublicationHead,
  target: PublicationTarget,
  store: ObjectStore,
  signal: AbortSignal,
  rawChunkSealer?: BoundRawChunkSealer,
): Promise<PreparedPublicationImage> {
  signal.throwIfAborted();
  const origin = publicationStoreOrigin(target);
  const revision = Number(head.revision);
  const base = head.basePointer;
  if (origin?.provider !== "s3" || !Number.isFinite(batch.receivedAt.getTime()) ||
      !Number.isSafeInteger(revision) || revision < 1 || String(revision) !== head.revision ||
      head.physicalWorkspace !== layoutComponent(batch.tenant.workspaceId) ||
      head.physicalSource !== layoutComponent(head.source) || head.physicalSession !== layoutComponent(head.sessionId) ||
      head.machineId !== liveMachineId(batch.tenant.workspaceId, TURN_ORIGIN_ID, batch.tenant.userId) ||
      head.prefix !== uploadGenerationPrefix(target.keyRoot + "/" + batch.tenant.orgId, head.generation) ||
      head.previousKey !== null ||
      (!!base !== !!batch.managedBase) ||
      (base && (base.org_id !== batch.tenant.orgId || base.workspace_id !== batch.tenant.workspaceId ||
        base.user_id !== batch.tenant.userId || base.machine_id !== head.machineId ||
        base.harness !== head.physicalSource || base.session_id !== head.physicalSession)) ||
      (batch.managedBase
        ? batch.managedBase.generation === head.generation || batch.managedBase.originSha256 !== origin.sha256
        : revision !== 1) ||
      !batch.records.length ||
      // The private turn kind is absent from the public delivery kind union.
      batch.records.some((record) => String(record.kind) !== TURN_KIND || record.origin_id !== TURN_ORIGIN_ID ||
        record.source !== head.source || record.session_id !== head.sessionId))
    throw refused("publication_direct_scope_mismatch");

  const stamp = batch.receivedAt.toISOString();
  const lines = batch.records.map((record) => liveLine(fitForScrub(record), stamp, directTurnRevisionProof(record)));
  const ticket = { ...batch, attemptToken: head.generation };
  return buildPublicationImage(ticket, head, lines, batch.receivedAt, target, store, signal,
    () => batch.receivedAt, rawChunkSealer, batch.managedBase);
}

async function buildPublicationImage(
 ticket:ImageTicket,head:PublicationHead,lines:string[],received:Date,target:PublicationTarget,store:ObjectStore,signal:AbortSignal,
 now:()=>Date,rawChunkSealer?:BoundRawChunkSealer,managedBase?:ManagedBase,
):Promise<PreparedPublicationImage>{
 const rawSealer=rawChunkSealer??sealRawChunk;
 const previous=await readPrevious(ticket,head,target,store,signal,managedBase),prev=previous?.manifest??null;
 if(!Number.isFinite(received.getTime()))throw refused("publication_stage_clock_invalid");
 const startedAt=prev?.session.started_at??new Date(Math.min(...lines.map(l=>lineTimeMs(l,received.getTime())),received.getTime())).toISOString();
 const location={prefix:head.prefix,workspaceId:head.physicalWorkspace,machineId:head.machineId,harness:head.physicalSource,sessionId:head.physicalSession,startDate:startedAt.slice(0,10)};
 const traceId=prev?.trace_id??derivedUuidV7(LIVE_OWNER+"\u001f"+head.generation+"\u001f"+head.source+"\u001f"+head.sessionId,Date.parse(startedAt));
 let captured:{key:string;body:Uint8Array;options?:PutOpts}|undefined;
 const capture={...store,backend:store.backend,async put(key,body,options){
  if(captured||body.byteLength>MAX_CHUNK)throw refused("publication_new_chunk_limit");
  captured={key:String(key),body,options};
  return {key,version:{eTag:"captured-not-published"} as ObjectVersion,size:body.byteLength,contentSha256:bytesSha(body),created:true};
 }} satisfies ObjectStore;
 const source=enc.encode(lines.join("\n")+"\n");
 if(source.byteLength>MAX_CHUNK)throw refused("publication_new_chunk_limit");
 const sealed=await rawSealer(capture,{location,format:"ndjson",seq:prev?.raw.chunks.length??0,epoch:prev?.raw.epoch??0,startOffset:prev?.raw.next_offset??0,source,traceId});
 if(!captured)throw refused("publication_chunk_codec_missing");
 const packed=captured as {key:string;body:Uint8Array;options?:PutOpts};
 const chunks=[...(prev?.raw.chunks??[]),sealed.entry];
 const manifest=nextManifest({batches:[[ticket.batchDigest,sealed.entry.seq]],prev,location,startedAt,
  sessionFields:{workspace_id:head.physicalWorkspace,machine_id:head.machineId,harness:head.physicalSource,session_id:head.physicalSession,started_at:startedAt},
  entry:sealed.entry,scrubVersion:sealed.scrub.version,traceId,contentSha256:await computeContentSha256(chunks),chunks,
  identity:admittedIdentity(prev,ticket.tenant.userId,head.sessionId),now:new Date(Math.max(now().getTime(),Date.parse(prev?.updated_at??"1970-01-01"))).toISOString()});
 // Derived objects belong to the exact old raw snapshot and namespace. They
 // are regenerated through the registered publication ports, never inherited.
 delete manifest.server;
 manifest.revision=Number(head.revision);
 manifest.writer.plugin_version="96bulls-background-publisher/1";
 manifest.extensions={...manifest.extensions,"96bulls.upload_publication":{v:1,generation:head.generation,publication:ticket.attemptToken,claim_token:ticket.claimToken}};
 const key=String(publicationManifestKey(location,ticket.attemptToken));
 await parseManifest(manifest,key);
 const body=enc.encode(JSON.stringify(manifest));
 if(body.byteLength>MAX_MANIFEST)throw refused("publication_manifest_limit");
 const row={org_id:ticket.tenant.orgId,workspace_id:ticket.tenant.workspaceId,harness:head.physicalSource,session_id:head.physicalSession,machine_id:head.machineId,
  user_id:ticket.tenant.userId,created_at:startedAt,last_activity_at:manifest.session.ended_at??manifest.raw.updated_at,event_count:chunks.reduce((n,c)=>n+(c.records??0),0),
  storage_provider:target.provider,bucket:target.bucket,manifest_key:key,content_sha256:"\\x"+manifest.raw.content_sha256,raw_bytes:manifest.raw.raw_bytes,chunk_count:chunks.length,
  raw_format:"ndjson",format_version:1,normalized_version:null,scrubbed:true,manifest_etag:null,revision:manifest.revision,trace_id:traceId,deleted_at:null};
 const baseCopies:PreparedPublicationImage["baseCopies"]=[];
 if(previous&&!head.previousKey){
  const oldLoc=parseSessionKey(previous.key)!;
  for(const entry of prev!.raw.chunks){
   if(entry.stored_bytes>MAX_CHUNK||!entry.stored_sha256)throw refused("publication_legacy_chunk_limit");
   baseCopies.push({sourceKey:String(rawChunkKey(oldLoc,entry.seq,entry.start_offset,entry.sha256,"ndjson")),
    spec:{groupIndex:head.groupIndex,key:String(rawChunkKey(location,entry.seq,entry.start_offset,entry.sha256,"ndjson")),sha256:entry.stored_sha256,bytes:entry.stored_bytes,kind:"raw"}});
  }
 }
 return {head,manifest,body,spec:{groupIndex:head.groupIndex,manifestKey:key,manifestSha256:bytesSha(body),manifestBytes:body.byteLength,rawSha256:manifest.raw.content_sha256,startedAt,pointerRow:row},
  newChunk:{spec:{groupIndex:head.groupIndex,key:packed.key,sha256:bytesSha(packed.body),bytes:packed.body.byteLength,kind:"raw"},body:packed.body,options:packed.options},baseCopies};
}
/** Copy a registered raw object. The exact hash ties a source read to the candidate's base manifest. */
export async function copyPublicationChunk(
 store:ObjectStore,spec:Pick<PublicationObjectSpec,"key"|"sha256"|"bytes">,sourceKey:string,signal:AbortSignal,
):Promise<PutAck>{
 signal.throwIfAborted();
 const existing=await store.head(objectKey(spec.key));
 if(existing&&existing.size===spec.bytes&&existing.metadata[META_CONTENT_SHA256]===spec.sha256)
  return {key:objectKey(spec.key),version:existing.version,contentSha256:spec.sha256,size:spec.bytes,created:false};
 const source=await store.getObject(objectKey(sourceKey));
 const bytes=await readCapped(source.body,spec.bytes);signal.throwIfAborted();
 if(!bytes||bytes.byteLength!==spec.bytes||bytesSha(bytes)!==spec.sha256)throw refused("publication_legacy_chunk_digest");
 // Independently verified by putPublicationObject, not replayed as user metadata.
 const{[META_CONTENT_SHA256]:_reserved,...metadata}=source.meta.metadata;
 return putPublicationObject(store,spec,bytes,signal,{metadata});
}

export async function writePublicationImage(
 ticket:PublicationTicket,image:PreparedPublicationImage,rpc:PublicationRpc,store:ObjectStore,signal:AbortSignal,target:PublicationTarget,
):Promise<unknown|null>{
 assertTargetProvider(target);
 await rpc.prepare(ticket,[image.spec],signal);
 const specs=[...image.baseCopies.map(c=>c.spec),image.newChunk.spec,
  {groupIndex:image.head.groupIndex,key:image.spec.manifestKey,sha256:image.spec.manifestSha256,bytes:image.body.byteLength,kind:"manifest" as const}];
 for(let i=0;i<specs.length;i+=128)await rpc.register(ticket,specs.slice(i,i+128),signal);
 for(const copy of image.baseCopies)await copyPublicationChunk(store,copy.spec,copy.sourceKey,signal);
 await putPublicationObject(store,image.newChunk.spec,image.newChunk.body,signal,image.newChunk.options);
 const ack=await putPublicationObject(store,{key:image.spec.manifestKey,sha256:image.spec.manifestSha256,bytes:image.body.byteLength},image.body,signal,{contentType:"application/json"});
 if(image.head.source==="_none"&&image.head.sessionId==="_origin")return null;
 const built=buildObjectLandedMessage({landed:{key:image.spec.manifestKey,provider:target.provider,bucket:target.bucket,size:image.body.byteLength,...(ack.version.eTag?{etag:ack.version.eTag}:{}),...(ack.version.version?{version:ack.version.version}:{})},
  orgId:ticket.tenant.orgId,manifest:image.manifest});
 if(built.status!=="enqueue")throw refused("publication_notification_invalid");
 return built.message;
}
