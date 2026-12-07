import {test,expect,afterEach,setDefaultTimeout} from "bun:test";
import {PGlite} from "@electric-sql/pglite";
import {btree_gin} from "@electric-sql/pglite/contrib/btree_gin";
import {pg_trgm} from "@electric-sql/pglite/contrib/pg_trgm";
import {readFileSync} from "node:fs";
import {join} from "node:path";
import {zstdDecompressSync} from "node:zlib";
import {sqlLedger,sqlTurnFence} from "../ledger-sql.ts";
import {LedgerUnavailableError} from "../ledger.ts";
import {prepareDelivery,deliveryAccount} from "../vendor/delivery/prepare.ts";
import {DELIVERY_MAPPING_VERSION} from "../vendor/delivery/delivery-contracts.ts";
import {readBufferedStage} from "../staging.ts";
import {RECOVERY_CONTENT_TYPE,RECOVERY_PROTOCOL} from "../recovery-protocol.ts";
import type {CurrentCustodyPacket} from "../custody-protocol.ts";
import {TURN_KIND,TURN_ORIGIN_ID,parseTurnBatch,turnRecordId} from "../turns.ts";
import {liveMachineId} from "../writer.ts";
import {normalizeRelayhistoryRecords,type RelayhistoryStreamRecord} from "../../../packages/pipeline/src/lib/pipeline/relayhistory-transform.ts";
import {projectRelayhistorySession} from "../../../packages/pipeline/src/lib/pipeline/relayhistory-projection.ts";
import {TENANT,batch,record,scratchStore,SIGNING_KEY,signedHeaders} from "./support.ts";
import {DIRECT_TURNS_BATCH_PATH,receiveDirectTurns} from "../direct-turns.ts";
import {orgFenceAuthorityKey} from "../ledger-s3.ts";
import {sqlUploadConsentStore} from "../upload-consent-sql.ts";
import {objectKey} from "../../shared/vendor.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
import {migrationFiles} from "./pglite-schema.ts";
setDefaultTimeout(30000);

const root=join(import.meta.dir,"../../.."),generation="a".repeat(64),epoch="3".repeat(64),identity="c".repeat(64),baseline="a".repeat(64);
const open:Array<()=>Promise<unknown>|void>=[];
afterEach(async()=>{for(const close of open.splice(0).reverse())await close()});

/** Same harness as frozen-custody.pglite.test.ts: every migration, the ingest role, a sealed empty frozen copy.
 * The aux job re-runs this suite under HOOPDB_MIGRATE_UNTIL (G4 cutoff): default-flag tests honour it; tests that exercise the 062020 turn gates pass `null` to apply every migration. */
async function fixture(until?:string|null){
 const db=new PGlite({extensions:{btree_gin,pg_trgm}});open.push(()=>db.close());const read=(p:string)=>readFileSync(join(root,p),"utf8");
 await db.exec(read("supabase/tests/supabase_shim.sql"));
 for(const f of SESSION_BOOTSTRAP_FILES)await db.exec(read(f));
 for(const f of migrationFiles(root,until))await db.exec(read("supabase/migrations/"+f));
 await db.exec("CREATE TABLE sessions.__96bulls_role_validation(name text PRIMARY KEY,generation text,status text);INSERT INTO sessions.__96bulls_role_validation VALUES('session_directory_search_worker','"+generation+"','pass')");
 const owner=async(name:string,p:unknown)=>(await db.query("SELECT sessions."+name+"($1::jsonb) AS r",[JSON.stringify(p)])).rows[0]!.r as any;
 await owner("ingest_lazy_policy_set",{baselineMode:"lazy-current",generation,sourceIdentitySha256:identity,controlEpoch:epoch,privacyBaselineSha256:baseline,retentionContractSha256:"b".repeat(64),sourceProofSha256:"d".repeat(64),validUntil:new Date(Date.now()+3600000).toISOString(),issuer:"relayhistory-cloud"});
 await owner("ingest_receipt_seat_initialize",{protocol:"delivery-acceptance-floor-v1",controlEpoch:epoch,capturedAt:"2026-11-04T00:00:00.000000Z",sourceSequences:["sessions.delivery_catalog_acceptance_seq","sessions.delivery_projection_acceptance_seq"].map((sequenceRegclass,i)=>({sequenceRegclass,sequenceOid:String(i+1),allocatedHighWater:"9007199254740993",isCalled:true,incrementBy:"1",cycle:false})),allocatedHighWater:"9007199254740993",generation,sourceIdentitySha256:identity,sourceProofSha256:"d".repeat(64)});
 const run=async(s:string,p:unknown[]=[])=>{await db.exec("BEGIN;SET LOCAL ROLE bulls96_session_ingest");try{const r=await db.query(s,p as never);await db.exec("COMMIT");return r as never}catch(e){await db.exec("ROLLBACK");throw e}};
 const ledger=sqlLedger(run,{acceptanceMode:"buffered",expectedGeneration:generation});
 const fs=scratchStore();open.push(fs.done);const deps={ledger,acceptanceMode:"buffered" as const,target:{store:fs.store,keyRoot:"96bulls"}};
 await db.query("INSERT INTO sessions.ingest_frozen_source_completeness(source_identity_sha256,control_epoch,privacy_baseline_sha256,org_count,record_rows,manifest_sha256,neon_snapshot) VALUES($1,$2,$3,0,0,$4,'{}')",[identity,epoch,baseline,"e".repeat(64)]);
 const rpc=async(fn:string,p:unknown)=>((await run("SELECT sessions."+fn+"($1::jsonb) AS r",[JSON.stringify(p)])) as any).rows[0].r;
 async function witnessFor(raw:any){
  const p=await prepareDelivery(TENANT,raw);
  return rpc("ingest_frozen_source_witness",{kind:"batch",tenant:TENANT,originId:p.originId,batchId:p.batchId,batchDigest:p.batchDigest,originalRecordCount:raw.records.length,
   candidates:p.records.map((r,i)=>({preparedOrd:i,recordId:r.record_id,revision:String(r.revision),revisionId:r.revision_id,candidateDigest:r.digest,source:r.source,sessionId:r.session_id}))}) as Promise<CurrentCustodyPacket>;
 }
 const stages=async()=>(await db.query("SELECT stage_key AS key,stage_sha256 AS sha256,stage_bytes::int AS bytes,group_ordinals AS \"groupOrdinals\" FROM sessions.ingest_stage_intents ORDER BY created_at")).rows as any[];
 return{db,deps,run,witnessFor,stages,store:fs.store};
}

const SESSION="7b0f5a8e-1c2d-4e3f-8a9b-0c1d2e3f4a5b";
function turn(index:number,over:Record<string,unknown>={}){
 const source=(over.source as string)??"claude";
 const payload={id:`${String(index).padStart(8,"0")}-aaaa-4bbb-8ccc-dddddddddddd`,org_id:TENANT.orgId,workspace_id:TENANT.workspaceId,source,session_id:SESSION,turn_index:index,
  session_owner:"user-1",role:"user",content:`turn ${index}`,actor_name:"Ada",actor_role:"owner",metadata_json:JSON.stringify({nativeCli:"claude",relaySession:{sessionId:SESSION}}),ts:"2026-11-05T12:00:00.123Z",tagged:true,...over};
 const record_id=turnRecordId(payload.workspace_id as string,source,payload.session_id as string,payload.turn_index as number);
 const revision=(over.revision as number|undefined)??1_793_000_000_000_000+index;
 delete (payload as any).revision;
 return {schema_version:1 as const,origin_id:TURN_ORIGIN_ID,record_id,revision_id:`turnrev:${record_id.slice(5)}:${revision}`,revision,kind:TURN_KIND as any,source,session_id:SESSION,operation:"upsert" as const,payload};
}
async function turnBatch(records:any[],batchId="turns-1"){
 return {schema_version:1 as const,origin_id:TURN_ORIGIN_ID,batch_id:batchId,job_id:"relayhistory-turns",generation:1,destination_id:"relayhistory",instance_id:"relayhistory-api",
  account_id:await deliveryAccount(TENANT),mapping_version:DELIVERY_MAPPING_VERSION,records};
}
const body=(b:unknown)=>JSON.stringify({protocolVersion:1,batch:b});

test("record id is the Neon row key; pinned vector shared with relayhistory-cloud",()=>{
 // The same literal is pinned in relayhistory-cloud lib/turns-forward.test.ts.
 expect(turnRecordId("default","claude","s-1",0)).toBe("turn:561b1d693ee08cfc15f125ffef9be7d76f0c117b7e9ff2672386c8ed37e13ebb");
});

test("parse: accepts only conversation_turn upserts of one session, bound to the signed tenant",async()=>{
 const ok=await turnBatch([turn(0),turn(1)]);
 expect(parseTurnBatch({protocolVersion:1,batch:ok},TENANT).records).toHaveLength(2);
 const refuse=async(mutate:(b:any)=>void,ident:{orgId:string;workspaceId:string}=TENANT)=>{const b=structuredClone(await turnBatch([turn(0),turn(1)]));mutate(b);
  try{parseTurnBatch({protocolVersion:1,batch:b},ident);return null}catch(e:any){return `${e.status}:${e.code}`}};
 expect(await refuse((b)=>{b.records[0].kind="session_event"})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.origin_id="origin-1";for(const r of b.records)r.origin_id="origin-1"})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[0].operation="delete";b.records[0].payload=null})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[1].session_id="other";b.records[1].payload.session_id="other"})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[0].payload.org_id="org-b"})).toBe("403:delivery_account_mismatch");
 expect(await refuse((b)=>{b.records[0].payload.workspace_id="ws-b"})).toBe("403:delivery_account_mismatch");
 expect(await refuse(()=>{}, {orgId:"org-b",workspaceId:TENANT.workspaceId})).toBe("403:delivery_account_mismatch");
 expect(await refuse((b)=>{b.records[0].record_id=b.records[1].record_id})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[1]=structuredClone(b.records[0]);b.records[1].revision_id="other"})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[0].payload.extra=1})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[0].payload.ts="2026-11-05T12:00:00Z"})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[0].payload.metadata_json="[]"})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[0].payload.turn_index=-1})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records[0].payload.role="tool"})).toBe("400:invalid_delivery");
 expect(await refuse((b)=>{b.records=[]})).toBe("400:invalid_delivery");
 // A token without a workspace keys turns under `default`, exactly as Neon does.
 const bare={orgId:TENANT.orgId,workspaceId:""};
 const r=turn(0,{workspace_id:"default"});r.record_id=turnRecordId("default","claude",SESSION,0);
 expect(parseTurnBatch({protocolVersion:1,batch:{...(await turnBatch([r])),account_id:await deliveryAccount(bare)}},bare).records).toHaveLength(1);
});

test("HTTP: turns land in the buffered stage through the normal custody + claim path, idempotently",async()=>{
 const {createIngestApp}=await import("../app.ts");
 const {CURRENT_CUSTODY_CONTENT_TYPE,CURRENT_CUSTODY_ACK_HEADER}=await import("../custody-protocol.ts");
 const f=await fixture(null);const logs:Record<string,unknown>[]=[];
 const mk=(custodySource:"relayhistory"|"frozen-supabase")=>createIngestApp({identify:()=>({...TENANT,scopes:["rth:sync"]}),deliver:f.deps,log:(x)=>logs.push(x),custodySource,turnFenceRegister:true});
 const capability=await mk("frozen-supabase").request("/v1/turns/capabilities");
 expect(capability.status).toBe(204);
 expect(capability.headers.get("x-relay-turn-fence")).toBe("registered-v1");
 const b1=await turnBatch([turn(0),turn(1,{role:"assistant",content:"card 4111 1111 1111 1111 here"})]);
 const r1=await mk("frozen-supabase").request("/v1/turns/batches",{method:"POST",headers:{"content-type":"application/json"},body:body(b1)});
 expect(r1.status).toBe(200);
 expect(r1.headers.get("x-relay-turn-fence")).toBe("registered-v1");
 const receipt=await r1.json() as any;
 expect(receipt).toMatchObject({protocolVersion:1,batchId:"turns-1",acceptanceLevel:"durable",acceptedRevisionIds:b1.records.map((r)=>r.revision_id)});
 expect(JSON.parse(r1.headers.get(CURRENT_CUSTODY_ACK_HEADER)!)).toMatchObject({version:1});
 expect(logs.find((l)=>l.route==="turns.batches")).toMatchObject({outcome:"accepted_buffered",count:2});
 // The stored records are the scrubbed turn rows, under the session's own (source, session) group.
 const [stage]=await f.stages();
 const decoded=await readBufferedStage(f.store,stage,(x)=>new Uint8Array(zstdDecompressSync(x)));
 expect(decoded.groups.map((g:any)=>[g.source,g.sessionId])).toEqual([["claude",SESSION]]);
 const lines=decoded.groups.flatMap((g:any)=>g.lines.map((l:string)=>({...JSON.parse(l),source:g.source,session_id:g.sessionId})));
 expect(lines.map((l:any)=>[l.kind,l.source,l.session_id,l.payload.turn_index])).toEqual([[TURN_KIND,"claude",SESSION,0],[TURN_KIND,"claude",SESSION,1]]);
 expect(lines[1].payload.content).not.toContain("4111 1111 1111 1111");
 expect(JSON.parse(lines[0].payload.metadata_json)).toEqual({nativeCli:"claude",relaySession:{sessionId:SESSION}});
 // Same batch again: the content-addressed receipt replays; nothing new is staged.
 const again=await mk("frozen-supabase").request("/v1/turns/batches",{method:"POST",headers:{"content-type":"application/json"},body:body(b1)});
 expect(again.status).toBe(200);expect(await again.json()).toEqual(receipt);
 expect(await f.stages()).toHaveLength(1);
 // relayhistory custody mode: the witness comes in relayhistory's private envelope, as for a batch.
 const b2=await turnBatch([turn(0,{content:"replaced",revision:1_793_000_000_000_900})],"turns-2");
 const packet=await f.witnessFor(b2);
 const envelope=JSON.stringify({protocol:"relay-ingest-custody-v1",original:{bodyBase64:Buffer.from(body(b2)).toString("base64"),contentEncoding:"identity"},...packet});
 const r2=await mk("relayhistory").request("/v1/turns/batches",{method:"POST",headers:{"content-type":CURRENT_CUSTODY_CONTENT_TYPE},body:envelope});
 expect(r2.status).toBe(200);
 expect(r2.headers.get("x-relay-turn-fence")).toBe("registered-v1");
 expect(await f.stages()).toHaveLength(2);
 // Default custody mode with no witness fails closed (503), exactly like a batch.
 const r3=await mk("relayhistory").request("/v1/turns/batches",{method:"POST",headers:{"content-type":"application/json"},body:body(await turnBatch([turn(5)],"turns-3"))});
 expect(r3.status).toBe(503);
 expect(r3.headers.get("x-relay-turn-fence")).toBe("registered-v1");
});

test("HTTP: the private kind is never accepted on the public delivery route, and turns route refuses delivery records",async()=>{
 const {createIngestApp}=await import("../app.ts");
 const f=await fixture();
 const app=createIngestApp({identify:()=>({...TENANT,scopes:["rth:sync"]}),deliver:f.deps,log:()=>{},custodySource:"frozen-supabase"});
 const pub=await app.request("/v1/delivery/batches",{method:"POST",headers:{"content-type":"application/json"},body:body(await turnBatch([turn(0)]))});
 expect(pub.status).toBe(422);expect((await pub.json() as any).error.code).toBe("unsupported_evidence");
 expect(pub.headers.get("x-relay-turn-fence")).toBeNull();
 const reserved=await batch([record({record_id:"reserved-origin",origin_id:TURN_ORIGIN_ID})],{origin_id:TURN_ORIGIN_ID});
 const reservedResponse=await app.request("/v1/delivery/batches",{method:"POST",headers:{"content-type":"application/json"},body:body(reserved)});
 expect(reservedResponse.status).toBe(400);expect((await reservedResponse.json() as any).error.code).toBe("invalid_delivery");
 const recovered=await prepareDelivery(TENANT,reserved);
 const recoveryResponse=await app.request("/v1/delivery/recovery",{method:"POST",headers:{"content-type":RECOVERY_CONTENT_TYPE},body:JSON.stringify({protocol:RECOVERY_PROTOCOL,prepared:recovered,custody:await f.witnessFor(reserved)})});
 expect(recoveryResponse.status).toBe(400);expect((await recoveryResponse.json() as any).error.code).toBe("invalid_delivery");
 const priv=await app.request("/v1/turns/batches",{method:"POST",headers:{"content-type":"application/json"},body:body(await batch([record({record_id:"r1"})]))});
 expect(priv.status).toBe(400);
 const noScope=createIngestApp({identify:()=>({...TENANT,scopes:["rth:read"]}),deliver:f.deps,log:()=>{},custodySource:"frozen-supabase"});
 expect((await noScope.request("/v1/turns/batches",{method:"POST",headers:{"content-type":"application/json"},body:body(await turnBatch([turn(0)]))})).status).toBe(403);
 expect(await f.stages()).toHaveLength(0);
});

test("SQL: ordinary selection rejects the reserved turns origin without writing a fence",async()=>{
 const f=await fixture(null);let refused:unknown;let bypass:unknown;
 await f.db.exec("SET ROLE bulls96_session_ingest");
 try {
  await f.db.query("SELECT sessions.ingest_set_session_uploads($1::jsonb)",[
   JSON.stringify({tenant:TENANT,originId:TURN_ORIGIN_ID,sessions:[["claude",SESSION]],enabled:false}),
  ]);
 } catch(error) { refused=error }
 try {
  await f.db.query("SELECT sessions.ingest_set_session_uploads_internal($1::jsonb)",[
   JSON.stringify({tenant:TENANT,originId:TURN_ORIGIN_ID,sessions:[["claude",SESSION]],enabled:false}),
  ]);
 } catch(error) { bypass=error } finally { await f.db.exec("RESET ROLE") }
 expect((refused as {code?:string})?.code).toBe("22023");
 expect((bypass as {code?:string})?.code).toBe("42501");
 expect((await f.db.query("SELECT count(*)::int AS n FROM sessions.upload_deletions WHERE org_id=$1 AND workspace_id=$2 AND user_id=$3 AND origin_id=$4",[
  TENANT.orgId,TENANT.workspaceId,TENANT.userId,TURN_ORIGIN_ID,
 ])).rows).toEqual([{n:0}]);
});

test("HTTP: turn-fence registration and capability are independently default-off",async()=>{
 const {createIngestApp}=await import("../app.ts");
 const f=await fixture();let registrations=0;
 const app=createIngestApp({identify:()=>({...TENANT,scopes:["rth:sync"]}),deliver:{...f.deps,ledger:{...f.deps.ledger,registerTurnSessions:async()=>{registrations++;return[]},turnFenceCapability:async()=>true}},log:()=>{},custodySource:"frozen-supabase"});
 expect((await app.request("/v1/turns/capabilities")).status).toBe(501);
 const response=await app.request("/v1/turns/batches",{method:"POST",headers:{"content-type":"application/json"},body:body(await turnBatch([turn(0)]))});
 expect(response.status).toBe(200);
 expect(response.headers.get("x-relay-turn-fence")).toBeNull();
 expect(registrations).toBe(0);
});

test("cross-origin erasure fences registered turns whether erasure or registration commits first",async()=>{
 const f=await fixture(null);
 await f.deps.ledger.registerTurnSessions!({tenant:TENANT,sessions:[["claude",SESSION]]});
 await f.db.query("INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,'another-user','desktop-origin','claude',$3)",[TENANT.orgId,TENANT.workspaceId,SESSION]);
 const materialized=await f.db.query("SELECT origin_id,source,session_id FROM sessions.upload_deletions WHERE org_id=$1 AND workspace_id=$2 AND user_id=$3 AND origin_id=$4",[TENANT.orgId,TENANT.workspaceId,TENANT.userId,TURN_ORIGIN_ID]);
 expect(materialized.rows).toEqual([{origin_id:TURN_ORIGIN_ID,source:"claude",session_id:SESSION}]);
 expect((await f.db.query("SELECT epoch::int AS epoch FROM sessions.ingest_fence_versions WHERE org_id=$1 AND workspace_id=$2 AND user_id=$3 AND origin_id=$4",[TENANT.orgId,TENANT.workspaceId,TENANT.userId,TURN_ORIGIN_ID])).rows).toEqual([{epoch:1}]);
 expect((await f.db.query("SELECT count(*)::int AS n FROM sessions.turn_writers WHERE org_id=$1 AND workspace_id=$2 AND user_id=$3",[TENANT.orgId,TENANT.workspaceId,TENANT.userId])).rows).toEqual([{n:0}]);
 await f.deps.ledger.registerTurnSessions!({tenant:TENANT,sessions:[["claude",SESSION]]});
 expect((await f.db.query("SELECT epoch::int AS epoch FROM sessions.ingest_fence_versions WHERE org_id=$1 AND workspace_id=$2 AND user_id=$3 AND origin_id=$4",[TENANT.orgId,TENANT.workspaceId,TENANT.userId,TURN_ORIGIN_ID])).rows).toEqual([{epoch:1}]);

 const later="7b0f5a8e-1c2d-4e3f-8a9b-0c1d2e3f4a6b";
 await f.db.query("INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,'another-user','desktop-origin','claude',$3)",[TENANT.orgId,TENANT.workspaceId,later]);
 expect(await f.deps.ledger.registerTurnSessions!({tenant:TENANT,sessions:[["claude",later]]})).toEqual([["claude",later]]);
 expect((await f.db.query("SELECT count(*)::int AS n FROM sessions.upload_deletions WHERE org_id=$1 AND workspace_id=$2 AND user_id=$3 AND origin_id=$4 AND session_id=$5",[TENANT.orgId,TENANT.workspaceId,TENANT.userId,TURN_ORIGIN_ID,later])).rows).toEqual([{n:1}]);
});

test("the signed direct receiver refuses an imported SQL turn fence before any evidence write", async () => {
  const f = await fixture(null);
  await f.db.exec("BEGIN; SET LOCAL ROLE service_role");
  await f.db.query("SELECT sessions.ingest_turn_fences_import($1::jsonb)", [JSON.stringify([{
    org_id: TENANT.orgId, workspace_id: TENANT.workspaceId, source: "claude", session_id: SESSION,
  }])]);
  await f.db.exec("COMMIT");

  const keyRoot = "fixture-root";
  await f.store.put(objectKey(orgFenceAuthorityKey(keyRoot, TENANT.orgId)), new TextEncoder().encode(JSON.stringify({
    v: 1, orgId: TENANT.orgId, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete",
    controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: 1,
  })));
  const consent = sqlUploadConsentStore(f.run);
  await consent.apply(TENANT, { mode: "all", confirmOrigins: [TURN_ORIGIN_ID] }, { trusted: true, nowMs: Date.now() });
  const bytes = new TextEncoder().encode(body(await turnBatch([turn(0)])));
  const req = new Request(new URL(DIRECT_TURNS_BATCH_PATH, "https://turns-direct.internal"), {
    method: "POST",
    body: bytes,
    headers: {
      "content-type": "application/json",
      ...signedHeaders({ ...TENANT, scopes: ["rth:sync"] }, "POST", DIRECT_TURNS_BATCH_PATH, bytes),
    },
  });
  const result = await receiveDirectTurns(req, "true", async () => ({
    signingKey: SIGNING_KEY,
    deliver: { target: { store: f.store, keyRoot } },
    turnFence: sqlTurnFence(f.run),
    uploadConsent: { store: consent },
    assertReady: async () => {},
    accept: async () => { throw new Error("fenced turns reached acceptance"); },
  }));
  expect(result.status).toBe(409);
  expect(result.headers.has("x-relay-turn-storage")).toBe(false);
  const tenantObjects = await f.store.list(objectKey(`${keyRoot}/${TENANT.orgId}`));
  expect(tenantObjects.items).toEqual([]);
});

test("operator user erase removes writer ids and refuses re-registration",async()=>{
 const f=await fixture(null);
 await f.deps.ledger.registerTurnSessions!({tenant:TENANT,sessions:[["claude",SESSION]]});
 const begun=await f.db.query<{result:{state:string}}>("SELECT sessions.operator_user_erase_begin('turn-user-erase',$1,$2,$3) AS result",[TENANT.orgId,TENANT.workspaceId,TENANT.userId]);
 expect(begun.rows[0]!.result.state).toBe("purging");
 expect((await f.db.query("SELECT count(*)::int AS n FROM sessions.turn_writers WHERE org_id=$1 AND workspace_id=$2 AND user_id=$3",[TENANT.orgId,TENANT.workspaceId,TENANT.userId])).rows).toEqual([{n:0}]);
 let refused:unknown;
 try{await f.deps.ledger.registerTurnSessions!({tenant:TENANT,sessions:[["claude",SESSION]]})}catch(error){refused=error}
 expect(refused).toBeInstanceOf(LedgerUnavailableError);
 expect((refused as LedgerUnavailableError).code).toBe("ledger_sqlstate_55000");
 await f.db.query("UPDATE sessions.operator_user_erasures SET state='bytes_verified',origins='{}',metadata_purged_at=clock_timestamp(),bytes_verified_at=clock_timestamp() WHERE request_id='turn-user-erase'");
 expect(await f.deps.ledger.registerTurnSessions!({tenant:TENANT,sessions:[["claude",SESSION]]})).toEqual([]);
 expect((await f.db.query("SELECT count(*)::int AS n FROM sessions.turn_writers WHERE org_id=$1 AND workspace_id=$2 AND user_id=$3",[TENANT.orgId,TENANT.workspaceId,TENANT.userId])).rows).toEqual([{n:1}]);
});

test("migration backfills exact-session deletions that predate the turn trigger",async()=>{
 const db=new PGlite({extensions:{btree_gin,pg_trgm}});open.push(()=>db.close());const read=(p:string)=>readFileSync(join(root,p),"utf8");
 await db.exec(read("supabase/tests/supabase_shim.sql"));
 for(const f of SESSION_BOOTSTRAP_FILES)await db.exec(read(f));
 // 062320 replaces 062020's ingest_turn_register (org admission hold), so it is held back too and applied after it.
 const HOLD="20261105062320_ingest_org_admission_fences.sql";
 // 062340 replaces 062320's release and status, so it follows 062320.
 const HISTORY="20261105062340_ingest_org_erasure_history.sql";
 for(const f of migrationFiles(root,null).filter((f)=>f!=="20261105062020_turns_forward_gates.sql"&&f!==HOLD&&f!==HISTORY))await db.exec(read("supabase/migrations/"+f));
 await db.query("INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,'older-user','desktop-origin','claude',$3)",[TENANT.orgId,TENANT.workspaceId,SESSION]);
 await db.exec(read("supabase/migrations/20261105062020_turns_forward_gates.sql"));
 if(migrationFiles(root,null).includes(HOLD))await db.exec(read("supabase/migrations/"+HOLD));
 if(migrationFiles(root,null).includes(HISTORY))await db.exec(read("supabase/migrations/"+HISTORY));
 expect((await db.query("SELECT fence_basis,registered_writer_seen FROM sessions.turn_session_fences WHERE org_id=$1 AND workspace_id=$2 AND source='claude' AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION])).rows).toEqual([{fence_basis:"live",registered_writer_seen:false}]);
});

test("turn-only canonical pointers stay addressable but their directory projection is tombstoned",async()=>{
 const f=await fixture(null);
 // Production's post-migration operator bootstrap grants this exact direct-DML surface.
 // Keep the fixture narrow: it has no search_index schema, which the full bootstrap also manages.
 await f.db.exec("GRANT USAGE ON SCHEMA sessions TO search_consumer_runtime;GRANT SELECT,INSERT,UPDATE ON sessions.session_directory TO search_consumer_runtime;CREATE POLICY search_consumer_trusted ON sessions.session_directory FOR ALL TO search_consumer_runtime USING(true) WITH CHECK(true)");
 await f.deps.ledger.registerTurnSessions!({tenant:TENANT,sessions:[["claude",SESSION]]});
 const pointer=[TENANT.orgId,TENANT.workspaceId,"claude",SESSION,liveMachineId(TENANT.workspaceId,TURN_ORIGIN_ID,TENANT.userId),TENANT.userId];
 await f.db.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
  VALUES($1,$2,$3,$4,$5,$6,'2026-11-05','2026-11-05','s3','bucket','turn-manifest','11111111-1111-4111-8111-111111111111')`,pointer);
 await f.db.exec("BEGIN;SET LOCAL ROLE search_consumer_runtime");
 try{
  await f.db.query(`INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at)
   VALUES($1,$2,'claude',$3,'2026-11-05','2026-11-05')`,[TENANT.orgId,TENANT.workspaceId,SESSION]);
  await f.db.exec("COMMIT");
 }catch(error){await f.db.exec("ROLLBACK");throw error}
 expect((await f.db.query("SELECT deleted_at IS NOT NULL AS hidden FROM sessions.session_directory WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION])).rows).toEqual([{hidden:true}]);
 expect((await f.db.query("SELECT count(*)::int AS n FROM sessions.session_index WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3 AND deleted_at IS NULL",[TENANT.orgId,TENANT.workspaceId,SESSION])).rows).toEqual([{n:1}]);
 // Erasure removes the personal writer registry row. The durable synthetic machine marker must
 // still keep a retry/unpublished-head projection hidden afterwards.
 await f.db.query("INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,'another-user','desktop-origin','claude',$3)",[TENANT.orgId,TENANT.workspaceId,SESSION]);
 expect((await f.db.query("SELECT count(*)::int AS n FROM sessions.turn_writers WHERE org_id=$1 AND workspace_id=$2 AND source='claude' AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION])).rows).toEqual([{n:0}]);
 expect((await f.db.query("SELECT registered_writer_seen FROM sessions.turn_session_fences WHERE org_id=$1 AND workspace_id=$2 AND source='claude' AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION])).rows).toEqual([{registered_writer_seen:true}]);
 await f.db.query("UPDATE sessions.session_directory SET deleted_at=NULL WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION]);
 expect((await f.db.query("SELECT deleted_at IS NOT NULL AS hidden FROM sessions.session_directory WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION])).rows).toEqual([{hidden:true}]);
 // The same durable witness also covers a fresh projector INSERT after the row was removed.
 await f.db.query("DELETE FROM sessions.session_directory WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION]);
 await f.db.exec("BEGIN;SET LOCAL ROLE search_consumer_runtime");
 try{
  await f.db.query(`INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at)
   VALUES($1,$2,'claude',$3,'2026-11-05','2026-11-05')`,[TENANT.orgId,TENANT.workspaceId,SESSION]);
  await f.db.exec("COMMIT");
 }catch(error){await f.db.exec("ROLLBACK");throw error}
 expect((await f.db.query("SELECT deleted_at IS NOT NULL AS hidden FROM sessions.session_directory WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION])).rows).toEqual([{hidden:true}]);
 await f.db.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
  VALUES($1,$2,'claude',$3,'desktop-1',$4,'2026-11-05','2026-11-05','s3','bucket','normal-manifest','22222222-2222-4222-8222-222222222222')`,[TENANT.orgId,TENANT.workspaceId,SESSION,TENANT.userId]);
 await f.db.query("UPDATE sessions.session_directory SET deleted_at=NULL WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION]);
 expect((await f.db.query("SELECT deleted_at IS NULL AS visible FROM sessions.session_directory WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,SESSION])).rows).toEqual([{visible:true}]);

 // Marker shape plus an ordinary erasure census row is not activation authority: with the
 // independently default-off registration absent, the exact marker stays on the ordinary path.
 const markerOnly="7b0f5a8e-1c2d-4e3f-8a9b-0c1d2e3f4a9b";
 await f.db.query("INSERT INTO sessions.upload_deletions(org_id,workspace_id,user_id,origin_id,source,session_id) VALUES($1,$2,'another-user','desktop-origin','claude',$3)",[TENANT.orgId,TENANT.workspaceId,markerOnly]);
 expect((await f.db.query("SELECT registered_writer_seen FROM sessions.turn_session_fences WHERE org_id=$1 AND workspace_id=$2 AND source='claude' AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,markerOnly])).rows).toEqual([{registered_writer_seen:false}]);
 await f.db.query(`INSERT INTO sessions.session_index(org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,trace_id)
  VALUES($1,$2,'claude',$3,$4,$5,'2026-11-05','2026-11-05','s3','bucket','marker-only','33333333-3333-4333-8333-333333333333')`,
  [TENANT.orgId,TENANT.workspaceId,markerOnly,liveMachineId(TENANT.workspaceId,TURN_ORIGIN_ID,TENANT.userId),TENANT.userId]);
 await f.db.exec("BEGIN;SET LOCAL ROLE search_consumer_runtime");
 try{
  await f.db.query(`INSERT INTO sessions.session_directory(org_id,workspace_id,harness,session_id,created_at,last_activity_at)
   VALUES($1,$2,'claude',$3,'2026-11-05','2026-11-05')`,[TENANT.orgId,TENANT.workspaceId,markerOnly]);
  await f.db.exec("COMMIT");
 }catch(error){await f.db.exec("ROLLBACK");throw error}
 expect((await f.db.query("SELECT deleted_at IS NULL AS visible FROM sessions.session_directory WHERE org_id=$1 AND workspace_id=$2 AND session_id=$3",[TENANT.orgId,TENANT.workspaceId,markerOnly])).rows).toEqual([{visible:true}]);
});

test("the service-role legacy fence import is bounded, idempotent, and fences a later writer",async()=>{
 const f=await fixture(null);
 const body=(await f.db.query<{s:string}>("SELECT prosrc s FROM pg_proc WHERE oid='sessions.ingest_turn_fences_import(jsonb)'::regprocedure")).rows[0]!.s;
 expect(body).toContain('ORDER BY org_id COLLATE "C",workspace_id COLLATE "C",source COLLATE "C",session_id COLLATE "C"');
 const legacy="7b0f5a8e-1c2d-4e3f-8a9b-0c1d2e3f4a7b";
 const rows=JSON.stringify([{org_id:TENANT.orgId,workspace_id:TENANT.workspaceId,source:"claude",session_id:legacy}]);
 await f.db.exec("BEGIN;SET LOCAL ROLE service_role");
 try{
  expect((await f.db.query("SELECT sessions.ingest_turn_fences_import($1::jsonb) AS result",[rows])).rows[0]!.result).toEqual({processed:1});
  expect((await f.db.query("SELECT sessions.ingest_turn_fences_import($1::jsonb) AS result",[rows])).rows[0]!.result).toEqual({processed:1});
  await f.db.exec("COMMIT");
 }catch(error){await f.db.exec("ROLLBACK");throw error}
 expect(await f.deps.ledger.registerTurnSessions!({tenant:TENANT,sessions:[["claude",legacy]]})).toEqual([["claude",legacy]]);
});

test("projection: turn records produce no transcript events or catalog rows; a later revision wins per key",()=>{
 const line=(r:any,at:string):RelayhistoryStreamRecord=>({kind:r.kind,origin_id:r.origin_id,record_id:r.record_id,revision:String(r.revision),operation:"upsert",received_at:at,payload:r.payload} as any);
 const a=turn(0),b=turn(0,{content:"replaced",revision:a.revision+5});
 const latest=normalizeRelayhistoryRecords([line(b,"2026-11-05T12:00:01.000Z"),line(a,"2026-11-05T12:00:00.000Z")]);
 expect(latest).toHaveLength(1);expect(latest[0]!.payload!.content).toBe("replaced");
 const projected=projectRelayhistorySession(latest,{orgId:TENANT.orgId,workspaceId:TENANT.workspaceId,source:"claude",sessionId:SESSION,machineId:"srv_x",userId:"user-1"} as any) as any;
 expect(projected.rows).toEqual([]);expect(projected.unprojected).toBe(1);
});

test("cross-repo: the batch relayhistory-cloud builds (lib/turns-forward.ts) parses and prepares unchanged",async()=>{
 // Regenerate: WRITE_TURN_FIXTURE=<this path> npx vitest run test/turns-forward.test.ts -t cross-repo (relayhistory-cloud).
 const wire=JSON.parse(readFileSync(join(import.meta.dir,"fixtures/relayhistory-turn-batch.json"),"utf8"));
 const rh={orgId:"org-a",workspaceId:"ws-a",userId:"user-a"};
 const parsed=parseTurnBatch(wire,rh);
 expect(parsed.records.map((r:any)=>[r.payload.turn_index,r.source])).toEqual([[0,"claude"],[1,"claude"]]);
 const prepared=await prepareDelivery(rh,parsed);
 expect(prepared.records.map((r)=>r.payload!.content)).toEqual(["hello","hi"]);
 expect(()=>parseTurnBatch(wire,{...rh,orgId:"org-b"})).toThrow();
});
