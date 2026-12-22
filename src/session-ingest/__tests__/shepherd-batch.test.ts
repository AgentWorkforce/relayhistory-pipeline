import { afterEach, describe, expect, test } from "bun:test";
import { createHash, randomBytes } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { MANIFEST_ADVANCED_CHANNEL, MANIFEST_ADVANCED_SQL } from "../../shared/manifest-advance.ts";
import { objectKey } from "../../shared/vendor.ts";
import { ADMISSION_HEADER, ADMISSION_QUEUED, receiptDir, writeOutcome } from "../async-admission.ts";
import { writeSessionEraseTombstones } from "../s3-erase-fence.ts";
import { fenceAuthorityKey } from "../ledger-s3.ts";
import type { SelfhostAdmissionConsumer } from "../selfhost-admission.ts";
import { selfhostIngestHttpServer, selfhostIngestRuntime, startSelfhostIngestService } from "../selfhost-server.ts";
import { selfhostIngestConfig } from "../selfhost-config.ts";
import { shepherdVerifier, validShepherdRequest } from "../shepherd-batch.ts";
import { TENANT, batch, record, scratchStore } from "./support.ts";

const close: Array<() => unknown> = [];
afterEach(async () => { for (const cleanup of close.splice(0).reverse()) await cleanup(); });
const config = { origin: "https://history.example.test", introspectUrl: "https://control.example.test", introspectSecret: "test-only" };
const route = "/v1/delivery/batches";
const token = () => "sh_hb_" + randomBytes(32).toString("base64url");
const origin_id = "relay-events:chatgpt";
const admission = JSON.stringify({version: 1, state: "admitted"});
const digest = (text: string) => createHash("sha256").update(text).digest("hex");

const session = "chatgpt-" + "1".repeat(64);
const event = "relay-note:" + "2".repeat(64);
const recordId = "chatgpt:" + session + ":" + event;

async function setup(mode: "sync" | "async" | "off" | "startup") {
  const { store, done } = scratchStore();
  close.push(done);
  await store.put(objectKey(fenceAuthorityKey("96bulls")), new TextEncoder().encode(JSON.stringify({
    v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete", controlMirror: "on",
    rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: Date.now(),
  })), { contentType: "application/json" });
  const item = record({ record_id: recordId, revision_id: recordId+":1", source: "chatgpt", origin_id, session_id: session,
    payload: { ts_ms: Date.now(), source_event_id: event, message_id: event, role: "assistant",
      envelope_type: "shepherd_handoff", envelope_record_json: JSON.stringify({connector:"chatgpt", direction:"note"}), text: "handoff" } });
  const body = JSON.stringify({ protocolVersion: 1, batch: await batch([item], { origin_id,
    instance_id:origin_id, batch_id:"relay-shepherd:"+digest(JSON.stringify([session,[item]])),
    job_id:"cloud-history-sync", destination_id:"relayhistory" }) });
  const notifications: unknown[] = [];
  let consumer: SelfhostAdmissionConsumer | undefined;
  const runtime = selfhostIngestRuntime({
    keyRoot: "96bulls", maxPerUser: 4, maxPerOrg: 32, ledger: "s3", s3EraseFence: true,
    ...(mode === "async" ? { admission: {mode, concurrency: 1, scanIntervalMs: 15000, maxAttempts: 3} } : {}),
  }, {
    // A successful commit should emit only the sealed live-index hint.
    hintSeal: { seal: async key => key.endsWith("/manifest.json") ? "sealed-key" : "unexpected-key" },
    run: async (text, args) => { notifications.push([text, args]); return { rows: [] }; },
    store, verify: async () => { throw new Error("unexpected fallback"); },
    ready: async () => true, close: async () => {},
  }, {startConsumer: false, onConsumer: c => { consumer = c; }});
  const used = new Set<string>();
  const verdict = { active: true, sub: TENANT.userId, org: TENANT.orgId, workspace: TENANT.workspaceId, role: "member",
    capture_policy: { version: 1, revision: 1, settings: {} }, scope: "shepherd:batch", exp: Math.floor(Date.now()/1000)+30,
    sha256: digest(body), bytes: Buffer.byteLength(body), aud: config.origin };
  const send = async (url: string | Request | URL, init?: RequestInit) => {
    expect(String(url)).toBe(config.introspectUrl + "/internal/v1/auth/shepherd-history-introspect");
    expect(init?.redirect).toBe("manual");
    expect(new Headers(init?.headers).get("authorization")).toBe("Bearer " + config.introspectSecret);
    const parsed = JSON.parse(String(init?.body));
    expect(parsed).toEqual({token: parsed.token, aud: config.origin});
    if (used.has(parsed.token)) return Response.json({active:false});
    used.add(parsed.token);
    return Response.json(verdict);
  };
  let port: number;
  if (mode === "startup" || mode === "off") {
    const control = createServer((req, res) => {
      if (req.url !== "/internal/v1/auth/shepherd-history-introspect" ||
          req.headers.authorization !== "Bearer " + config.introspectSecret) return res.writeHead(401).end();
      let raw = "";
      req.on("data", chunk => { raw += chunk; });
      req.on("end", () => {
        const body = JSON.parse(raw);
        used.add(body.token);
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify(body.aud === config.origin && !body.stage ? verdict : { active: false }));
      });
    });
    await new Promise<void>(resolve => control.listen(0, "127.0.0.1", resolve));
    close.push(() => { control.closeAllConnections(); control.close(); });
    const service = await startSelfhostIngestService({
      RELAYHISTORY_SELFHOST_INGEST: "true", RELAYHISTORY_INGEST_ORIGIN: config.origin,
      ...(mode === "startup" ? { RELAYHISTORY_SELFHOST_SHEPHERD_BATCH: "true" } : {}),
      RELAYCONTROL_INTROSPECT_URL: "http://127.0.0.1:" + (control.address() as AddressInfo).port,
      RELAYCONTROL_INTROSPECT_SECRET: config.introspectSecret,
      RELAYHISTORY_INGEST_DATABASE_URL: "postgresql://bulls96_session_ingest:pw@db.internal:5432/postgres",
      SESSION_POSTGRES_TLS_PROFILE: "supabase", LOCKER_BUCKET: "transcripts",
    }, { host: "127.0.0.1", port: 0, build: async () => runtime });
    close.push(() => service.close());
    port = service.port;
  } else {
    close.push(() => runtime.close());
    const server = selfhostIngestHttpServer(runtime, shepherdVerifier(config, {}, send as typeof fetch));
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    close.push(() => { server.closeAllConnections(); server.close(); });
    port = (server.address() as AddressInfo).port;
  }
  const root = "http://127.0.0.1:" + port;
  const post = (key = token(), text = body, headers: Record<string,string> = {}, path = route) => fetch(root+path, {
    method:"POST", body:text, headers: { authorization:"Bearer "+key, "content-type":"application/json",
      "x-agent-relay-capture-policy-revision":"1", ...headers },
  });
  const erase = () => writeSessionEraseTombstones(store, "96bulls", { ...TENANT, source: "chatgpt", sessionId: session }, Date.now());
  const inbox = () => store.list(objectKey("96bulls/.admission-inbox"));
  const canonical = () => store.list(objectKey("96bulls/" + TENANT.orgId + "/v1"));
  return { store, body, post, verdict, used, notifications, erase, inbox, canonical, drain: async () => { await consumer!.scan(); await consumer!.settle(); } };
}

describe("single-use shepherd batch grants", () => {
  test("default off, fail closed on a flag typo, no other route or encoding", async () => {
    expect(() => selfhostIngestConfig({ RELAYHISTORY_SELFHOST_INGEST: "true", RELAYHISTORY_SELFHOST_SHEPHERD_BATCH: "yes" }))
      .toThrow("RELAYHISTORY_SELFHOST_SHEPHERD_BATCH");
    const disabled = await setup("off");
    expect((await disabled.post()).status).toBe(401);
    expect(disabled.used.size).toBe(0);
    const enabled = await setup("startup");
    const key = token();
    expect((await enabled.post(key)).status).toBe(200);
    expect(enabled.used.has(key)).toBe(true);
    const s = await setup("sync");
    for (const path of [route+"?other", "/v1/turns/batches"]) expect((await s.post(token(),s.body,{},path)).status).toBe(401);
    expect((await s.post(token(),s.body,{"content-encoding":"gzip"})).status).toBe(401);
    expect((await s.post(token(),s.body,{"content-type":"text/plain"})).status).toBe(401);
    expect((await s.post("sh_hb_bad")).status).toBe(401);
    expect(s.used.size).toBe(0);
  });

  test("exact wire bytes, expiry, policy and single use are enforced before synchronous admission", async () => {
    const s = await setup("sync");
    expect((await s.post(token(),s.body.replace("handoff","changed"))).status).toBe(401);
    expect((await s.post(token(),s.body+" ")).status).toBe(401);
    expect((await s.post(token(),s.body,{"x-agent-relay-capture-policy-revision":"0"})).status).toBe(409);
    expect(s.notifications).toEqual([]);
    const one = token();
    const r = await s.post(one);
    expect(r.status).toBe(200);
    expect(r.headers.get(ADMISSION_HEADER)).toBe(admission);
    expect(await r.json()).toMatchObject({protocolVersion:1, acceptedRevisionIds:[recordId+":1"],unsupportedRevisionIds:[],acceptanceLevel:"durable"});
    expect((await s.post(one)).status).toBe(401);
    expect(s.notifications).toEqual([[MANIFEST_ADVANCED_SQL, [MANIFEST_ADVANCED_CHANNEL, ["sealed-key"]]]]);
    s.verdict.exp = Math.floor(Date.now() / 1000) + 120;
    expect((await s.post()).status).toBe(401);
    s.verdict.exp = 1;
    expect((await s.post()).status).toBe(401);
  });

  test("wrong audience, added privileges, malformed capture and non-chat records are refused", async () => {
    const s = await setup("sync");
    s.verdict.aud = "https://elsewhere.test";
    expect((await s.post()).status).toBe(401);
    s.verdict.aud = config.origin;
    s.verdict.capture_policy.revision = 0;
    expect((await s.post()).status).toBe(503);
    s.verdict.capture_policy.revision = 1;
    const changed = s.body.replace('"source":"chatgpt"', '"source":"desktop"');
    s.verdict.sha256 = digest(changed);
    expect((await s.post(token(),changed)).status).toBe(400);
    Object.assign(s.verdict, {scopes:["rth:sync"], machine_id:"not-allowed"});
    expect((await s.post(token(),changed)).status).toBe(503);
  });

  test("only an explicit inactive response is a credential refusal, outages are retryable", async () => {
    for (const [response, status] of [
      [Response.json({ active: false }), 401],
      [new Response(null, { status: 401 }), 503],
      [new Response(null, { status: 302 }), 503],
      [new Response(" ".repeat(32768) + '{"active":false}'), 503],
    ] as const) {
      const verify = shepherdVerifier(config, {}, (async () => response) as typeof fetch);
      await expect(verify(token())).rejects.toMatchObject({ status });
    }
  });

  test("a synchronous grant cannot revive an erased session", async () => {
    const s = await setup("sync");
    await s.erase();
    const response = await s.post();
    expect(response.status).toBe(409);
    expect(await response.json()).toMatchObject({ error: { code: "operator_session_erased" } });
    expect((await s.canonical()).items).toEqual([]);
    expect(s.notifications).toEqual([]);
  });

  test("an erase after enqueue is unconfirmed without requeue, even on fresh grants with identical bytes", async () => {
    const s = await setup("async");
    expect((await s.post()).status).toBe(202);
    await s.erase();
    await s.drain();
    const before = await s.inbox();
    expect(before.items.some(item => item.key.endsWith("/outcome-refused.json"))).toBe(true);
    for (let i = 0; i < 2; i++) {
      const refused = await s.post();
      expect(refused.status).toBe(503);
      expect(refused.headers.get(ADMISSION_HEADER)).toBeNull();
      expect(await refused.json()).toMatchObject({ error: { code: "admission_unconfirmed" } });
    }
    expect(await s.inbox()).toEqual(before);
    expect((await s.canonical()).items).toEqual([]);
    expect(s.notifications).toEqual([]);
  });

  test("canonical origin and workspace vocabulary match Control", async () => {
    const s = await setup("sync");
    s.verdict.aud = config.origin + "/";
    const verify = shepherdVerifier(config, {}, (async () => Response.json(s.verdict)) as typeof fetch);
    for (const workspace of ["team.prod","team:prod"]) {
      s.verdict.workspace = workspace;
      expect((await verify(token())).workspaceId).toBe(workspace);
    }
    s.verdict.workspace = "../tenant";
    await expect(verify(token())).rejects.toMatchObject({status:503});
    s.verdict.workspace = TENANT.workspaceId;
    s.verdict.aud = "https://user@history.example.test/";
    await expect(verify(token())).rejects.toMatchObject({status:401});
  });

  test("refuse generic transcripts and opaque metadata even with a matching grant", async () => {
    const s = await setup("sync");
    for (const extra of [{envelope_type:"conversation",text:"raw chat"},{transcript:["raw chat"]},
        {envelope_record_json:'{"connector":"chatgpt","direction":"note","extra":"raw chat"}'},
        {role:"user"}, {text:"x".repeat(16385)}]) {
      const raw = JSON.parse(s.body);
      Object.assign(raw.batch.records[0].payload,extra);
      const body = JSON.stringify(raw);
      s.verdict.sha256 = digest(body);
      s.verdict.bytes = Buffer.byteLength(body);
      expect((await s.post(token(),body)).status).toBe(400);
    }
    expect(s.notifications).toEqual([]);
    for (const direction of ["received","sent","tool","note"]) {
      const raw = JSON.parse(s.body);
      const r = raw.batch.records[0];
      const source = "relay-"+direction+":"+"3".repeat(64);
      r.record_id = "chatgpt:"+session+":"+source;
      r.revision_id = r.record_id+":1";
      r.payload.source_event_id = r.payload.message_id = source;
      r.payload.envelope_record_json = JSON.stringify({connector:"chatgpt",direction});
      r.payload.envelope_type = direction === "note" ? "shepherd_decision" : "relay_message";
      if (direction === "received") {
        r.kind = "history";
        delete r.payload.role; delete r.payload.message_id; delete r.payload.text;
        r.payload.prompt = "verified message";
      }
      if (direction === "tool") Object.assign(r.payload, {envelope_type:"tool_result",role:"tool_result",
        tool_name:"get_event",text:"get_event: ok",envelope_record_json:JSON.stringify({status:"ok",durationMs:5})});
      expect(validShepherdRequest(raw)).toBe(true);
      if (direction === "tool") {
        r.payload.text = "raw arguments";
        expect(validShepherdRequest(raw)).toBe(false);
      }
    }
  });

  test("one attempt refused while another is pending cannot produce a terminal refusal", async () => {
    const s = await setup("async");
    const pending = await s.post();
    expect(pending.status).toBe(202);
    const {receiptId} = await pending.json() as {receiptId:string};
    await writeOutcome(s.store,receiptDir("96bulls",TENANT,origin_id,receiptId),
      {v:1,state:"refused",code:"privacy",atMs:Date.now()});
    expect((await s.post()).status).toBe(503);
    await s.drain();
    expect((await s.post()).status).toBe(200);
  });

  test("S3 ledger: a queued receipt becomes admitted only after the consumer commits", async () => {
    const s = await setup("async");
    const response = await s.post();
    expect(response.status).toBe(202);
    expect(response.headers.get(ADMISSION_HEADER)).toBe(ADMISSION_QUEUED);
    const queued = await response.json() as {receiptId:string};
    expect(queued).not.toHaveProperty("acceptanceLevel");
    expect(s.notifications).toEqual([]);
    await s.drain();
    const retried = await s.post();
    expect(retried.status).toBe(200);
    expect(s.notifications).toEqual([[MANIFEST_ADVANCED_SQL, [MANIFEST_ADVANCED_CHANNEL, ["sealed-key"]]]]);
    expect(retried.headers.get(ADMISSION_HEADER)).toBe(admission);
    expect(await retried.json()).toMatchObject({receiptId:queued.receiptId,protocolVersion:1,unsupportedRevisionIds:[],acceptedRevisionIds:[recordId+":1"],acceptanceLevel:"durable"});
  });
});
