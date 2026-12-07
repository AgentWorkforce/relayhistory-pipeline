import {test,expect} from "bun:test";
import {bufferedGcTick,sqlBufferedGcLedger,BufferedGcError,type BufferedGcLedger} from "../buffered-gc.ts";
import type {BufferedGcTicket} from "../buffered-protocol.ts";
const key=(n:number)=>"96bulls/org-a/buffered-batches/v1/ws=ws-a/m=srv_"+"0".repeat(32)+"/b="+String(n).padStart(32,"0")+"-"+"c".repeat(16)+"-"+"d".repeat(32)+".staged.ndjson.zst";
const uuid=(n:number)=>"00000000-0000-4000-8000-"+String(n).padStart(12,"0");
function cleanupTicket(n:number):BufferedGcTicket{
 return {key:key(n),sha256:"e".repeat(64),bytes:10,groupOrdinals:[[0]],stageToken:uuid(n),claimToken:uuid(1000+n),leaseToken:uuid(2000+n),
  rowVersion:"2",resetEpoch:"0",receiptState:"acknowledged",phase:"cleanup",cleanupState:"retired",keepOrdinals:[],keepGroupIndexes:[]} as BufferedGcTicket;
}
// The barrier already exists: ensureBufferedBarrier reads it back and returns its version.
function barrierStore(){
 return {getObject:async(k:string)=>{
  const n=Number(k.split("/b=")[1]!.slice(0,32));const t=cleanupTicket(n);
  const bytes=new TextEncoder().encode(JSON.stringify({v:1,kind:"buffered-redaction",stage_token:t.stageToken,claim_token:t.claimToken,original_sha256:t.sha256}));
  return {body:new ReadableStream({start(c){c.enqueue(bytes);c.close()}}),meta:{version:{version:"barrier-"+n}}};
 },put:async()=>{throw Error("unexpected_put")}} as any;
}
function fakeLedger(script:Array<BufferedGcTicket[]|Error>,deferral:boolean|Error=true){
 const calls:number[]=[],finished:string[]=[],defers:string[]=[];let i=0;
 const ledger:BufferedGcLedger={
  async claim(limit){calls.push(limit);const next=script[i++]??[];if(next instanceof Error)throw next;return next},
  async defer(){defers.push("after-claim-"+calls.length);if(deferral instanceof Error)throw deferral;return deferral},
  async prepare(){throw Error("unexpected_prepare")},async swap(){throw Error("unexpected_swap")},
  async finish(t,version){finished.push(t.stageToken+"@"+version);return true},
 };
 return {ledger,calls,finished,defers};
}
const deps=(ledger:BufferedGcLedger,erased:string[]=[])=>({ledger,store:barrierStore(),keyRoot:"96bulls" as const,
 eraser:{eraseObjectExcept:async(k:string,v:string)=>{erased.push(k+"@"+v)}} as any});

test("tick issues one single-ticket claim per slot and preserves the per-tick ticket bound",async()=>{
 const f=fakeLedger([[],[cleanupTicket(1)],[],[cleanupTicket(2)],[]]),erased:string[]=[];
 expect(await bufferedGcTick(deps(f.ledger,erased),5)).toEqual({examined:2,finished:2,deferred:0,overBudget:0});
 expect(f.calls).toEqual([1,1,1,1,1]);
 expect(f.finished).toEqual([uuid(1)+"@barrier-1",uuid(2)+"@barrier-2"]);
 expect(erased).toEqual([key(1)+"@barrier-1",key(2)+"@barrier-2"]);
});
test("a claim statement timeout defers that head once and ends the tick after earlier committed claims",async()=>{
 const f=fakeLedger([[cleanupTicket(1)],[],new BufferedGcError("sql_57014"),[cleanupTicket(4)]]);
 expect(await bufferedGcTick(deps(f.ledger),5)).toEqual({examined:1,finished:1,deferred:1,overBudget:1});
 // Work before the failed claim is already durable; exactly one deferral follows it and nothing else runs.
 expect(f.calls).toEqual([1,1,1]);expect(f.defers).toEqual(["after-claim-3"]);expect(f.finished).toEqual([uuid(1)+"@barrier-1"]);
});
test("an over-budget claim with every candidate busy is still counted, never silent",async()=>{
 const f=fakeLedger([new BufferedGcError("sql_57014"),[cleanupTicket(2)]],false);
 expect(await bufferedGcTick(deps(f.ledger),5)).toEqual({examined:0,finished:0,deferred:0,overBudget:1});
 expect(f.calls).toEqual([1]);expect(f.defers).toEqual(["after-claim-1"]);
});
test("a failed deferral fails the tick with its own error",async()=>{
 for(const failure of [new BufferedGcError("sql_57014"),new BufferedGcError("sql_22023"),new BufferedGcError("sql_defer"),Error("socket")]){
  const f=fakeLedger([[],new BufferedGcError("sql_57014"),[cleanupTicket(3)]],failure);
  await expect(bufferedGcTick(deps(f.ledger),5)).rejects.toBe(failure);
  expect(f.calls).toEqual([1,1]);expect(f.defers).toEqual(["after-claim-2"]);
 }
});
test("every other claim error propagates without a deferral, including the codes that collect defers",async()=>{
 for(const code of ["sql_40001","sql_55P03","sql_RH041","sql_failed","sql_tickets","sql_result"]){
  const f=fakeLedger([new BufferedGcError(code)]);
  await expect(bufferedGcTick(deps(f.ledger),3)).rejects.toMatchObject({code});
  expect(f.defers).toEqual([]);
 }
 // Only a BufferedGcError carries the ledger's code; a foreign error with the same code field is not a timeout.
 const foreign=Object.assign(Error("foreign"),{code:"sql_57014"});
 const f=fakeLedger([foreign]);
 await expect(bufferedGcTick(deps(f.ledger),3)).rejects.toBe(foreign);expect(f.defers).toEqual([]);
});
test("collect deferral rules are unchanged and the limit stays bounded",async()=>{
 const f=fakeLedger([[cleanupTicket(1)]]);
 const d=deps(f.ledger);d.eraser={eraseObjectExcept:async()=>{throw new BufferedGcError("sql_57014")}} as any;
 expect(await bufferedGcTick(d,1)).toEqual({examined:1,finished:0,deferred:1,overBudget:0});
 // RH041: the user is under an operator user erase (20261105058010); GC finish is refused until it is verified.
 const r=fakeLedger([[cleanupTicket(1)]]);const rd=deps(r.ledger);rd.eraser={eraseObjectExcept:async()=>{throw new BufferedGcError("sql_RH041")}} as any;
 expect(await bufferedGcTick(rd,1)).toEqual({examined:1,finished:0,deferred:1,overBudget:0});
 const g=fakeLedger([[cleanupTicket(1)]]);const e=deps(g.ledger);e.eraser={eraseObjectExcept:async()=>{throw new BufferedGcError("barrier_unexpected_content")}} as any;
 await expect(bufferedGcTick(e,1)).rejects.toMatchObject({code:"barrier_unexpected_content"});
 for(const limit of [0,-1,1.5,101,Number.NaN])await expect(bufferedGcTick(deps(fakeLedger([]).ledger),limit)).rejects.toMatchObject({code:"claim_limit"});
});
test("the SQL deferral sends exactly {limit:1,generation,defer:true} and accepts only an empty-ticket 0|1 result",async()=>{
 const generation="b".repeat(64),sent:Array<[string,unknown]>=[];let result:unknown={tickets:[],deferred:1};
 const ledger=sqlBufferedGcLedger({query:async(sql,params)=>{sent.push([sql,JSON.parse(String(params[0]))]);return {rows:[{result}]}}},generation);
 expect(await ledger.defer()).toBe(true);
 expect(sent).toEqual([["SELECT sessions.ingest_buffer_gc_claim($1::jsonb) AS result",{limit:1,generation,defer:true}]]);
 result={tickets:[],deferred:0};expect(await ledger.defer()).toBe(false);
 for(const bad of [{tickets:[]},{tickets:[],deferred:2},{tickets:[],deferred:"1"},{tickets:[],deferred:true},{tickets:[cleanupTicket(1)],deferred:1},{deferred:1},[]]){
  result=bad;await expect(ledger.defer()).rejects.toMatchObject({code:bad instanceof Array?"sql_result":"sql_defer"});
 }
 // The default claim input is unchanged: no defer key.
 result={tickets:[]};sent.length=0;expect(await ledger.claim(1)).toEqual([]);
 expect(sent[0]![1]).toEqual({limit:1,generation});
});
