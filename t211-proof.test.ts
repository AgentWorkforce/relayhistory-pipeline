import {expect,test} from "bun:test";
import {streamRig,ctx,reconciled} from "./src/session-pipeline/__tests__/stream-rig.ts";
import {captureLogs} from "./src/session-pipeline/__tests__/search-index-skip-flags-harness.ts";
import {closeReplayTemplate} from "./src/session-pipeline/__tests__/replay-fixture.ts";

test("repeated hosted stream deadlines",async()=>{
  const cleanup:Array<()=>Promise<unknown>>=[];
  const realNow=Date.now;
  try {
    for (const phases of [["cold-control"], ["scan","scan","reserve","scan","scan","control"]]) {
    const s=await streamRig(cleanup);
    let ms=Date.parse("2026-11-01T12:00:00Z");
    Date.now=()=>ms;
    s.rt.deps.now=()=>ms;
    s.rt.deps.search={...s.rt.deps.search!,now:()=>new Date(ms)};
    const select=s.r.fake.ch.select.bind(s.r.fake.ch);
    for(const phase of phases){
      const deadline=ms+240000;
      let pages=0,scanned=0;
      s.r.fake.ch.select=async(q,o)=>{
        const rows=await select(q,o);
        if(q.includes("ORDER BY ts, session_id")){
          pages++;scanned+=rows.length;
          if(phase==="scan")ms=deadline+1;
          if(phase==="reserve")ms=deadline-10000;
        }
        return rows as never;
      };
      const before=s.r.reads.count;
      const result=await captureLogs(()=>s.handler({Records:s.messages.slice(0,1)} as never,ctx(300000) as never));
      const [row]=reconciled(result.lines);
      console.log(JSON.stringify({phase,pages,scanned,gets:s.r.reads.count-before,inserted:row?.inserted,deleted:row?.deleted,complete:row?.ok}));
      expect(row?.ok).toBe(phase.endsWith("control"));
      expect(row?.deleted).toBe(0);
      if(phase==="reserve" || phase==="cold-control")expect(row?.inserted).toBe(24);
      else expect(row?.inserted).toBe(0);
      ms+=300000;
    }
    Date.now=realNow;
    }
  }finally{
    Date.now=realNow;
    for(const close of cleanup.reverse())await close();
    await closeReplayTemplate();
  }
},120000);
