import { afterEach, describe, expect, test } from "bun:test";
import { createHash, randomBytes } from "node:crypto";
import { zstdDecompressSync } from "node:zlib";
import type { AddressInfo } from "node:net";
import { MANIFEST_ADVANCED_CHANNEL, MANIFEST_ADVANCED_SQL } from "../../shared/manifest-advance.ts";
import { objectKey } from "../../shared/vendor.ts";
import { enableLogMode, logKeys } from "../ledger-log.ts";
import { prepareDelivery } from "../vendor/delivery/prepare.ts";
import { admitMessage } from "../admission-consumer.ts";
import { admissionStatus, enqueueAdmission, readInbox, decodeInbox, beginPrivacyControl, settlePrivacyControl, pendingAdmissions, ADMISSION_HEADER, ADMISSION_QUEUED, receiptDir, writeOutcome } from "../async-admission.ts";
import { fenceAuthorityKey } from "../ledger-s3.ts";
import { deadLetterKey, type SelfhostAdmissionConsumer } from "../selfhost-admission.ts";
import { selfhostIngestHttpServer, selfhostIngestRuntime } from "../selfhost-server.ts";
import { selfhostIngestConfig } from "../selfhost-config.ts";
import { shepherdVerifier } from "../shepherd-batch.ts";
import { validShepherdRequest } from "../shepherd-request.ts";
import { MemoryLedger, TENANT, batch, record, scratchStore } from "./support.ts";

const close: Array<() => unknown> = [];
afterEach(async () => { for (const cleanup of close.splice(0).reverse()) await cleanup(); });
const config = { origin: "https://history.example.test", introspectUrl: "https://control.example.test", introspectSecret: "test-only" };
const env = { RELAYHISTORY_SELFHOST_SHEPHERD_SECRET: randomBytes(24).toString("base64url") };
const route = "/v1/delivery/batches";
const token = () => "sh_hb_" + randomBytes(32).toString("base64url");
const origin_id = "relay-events:chatgpt";
const admission = JSON.stringify({version: 1, state: "admitted"});
const digest = (text: string) => createHash("sha256").update(text).digest("hex");

const session = "chatgpt-" + "1".repeat(64);
const event = "relay-note:" + "2".repeat(64);
const recordId = "chatgpt:" + session + ":" + event;

async function setup(mode: "sync" | "async" | "off") {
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
  let clock = Date.now();
  let consumer: SelfhostAdmissionConsumer | undefined;
  const runtime = selfhostIngestRuntime({
    shepherdBatch: mode !== "off", ledgerLogCommit: "off", keyRoot: "96bulls", maxPerUser: 4, maxPerOrg: 32, ledger: "s3",
    ...(mode === "async" ? { admission: {mode, concurrency: 1, scanIntervalMs: 15000, maxAttempts: 3} } : {}),
  }, {
    // A successful commit should emit only the sealed live-index hint.
    hintSeal: { seal: async key => key.endsWith("/manifest.json") ? "sealed-key" : "unexpected-key" },
    run: async (text, args) => { notifications.push([text, args]); return { rows: [] }; },
    store, verify: async () => { throw new Error("unexpected fallback"); },
    ready: async () => true, close: async () => {},
  }, {nowMs: () => clock, startConsumer: false, onConsumer: c => { consumer = c; }});
  close.push(() => runtime.close());
  const used = new Set<string>();
  const verdict = { active: true, sub: TENANT.userId, org: TENANT.orgId, workspace: TENANT.workspaceId, role: "member",
    capture_policy: { version: 1, revision: 1, settings: {} }, scope: "shepherd:batch", exp: Math.floor(Date.now()/1000)+30,
    sha256: digest(body), bytes: Buffer.byteLength(body), aud: config.origin };
  const send = async (url: string | Request | URL, init?: RequestInit) => {
    expect(String(url)).toBe(config.introspectUrl + "/internal/v1/auth/shepherd-history-introspect");
    expect(init?.redirect).toBe("manual");
    expect(new Headers(init?.headers).get("authorization")).toBe("Bearer " + env.RELAYHISTORY_SELFHOST_SHEPHERD_SECRET);
    const parsed = JSON.parse(String(init?.body));
    expect(parsed).toEqual({token: parsed.token, aud: config.origin});
    if (used.has(parsed.token)) return Response.json({active:false});
    used.add(parsed.token);
    return Response.json(verdict);
  };
  const server = selfhostIngestHttpServer(runtime, mode === "off" ? undefined : shepherdVerifier(config, env, send as typeof fetch));
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  close.push(() => { server.closeAllConnections(); server.close(); });
  const root = "http://127.0.0.1:" + (server.address() as AddressInfo).port;
  const post = (key = token(), text = body, headers: Record<string,string> = {}, path = route) => fetch(root+path, {
    method:"POST", body:text, headers: { authorization:"Bearer "+key, "content-type":"application/json",
      "x-agent-relay-capture-policy-revision":"1", ...headers },
  });
  return { store, body, post, verdict, used, notifications, advance: () => { clock += 120_000; }, status: () => consumer!.status(), drain: async () => { await consumer!.scan(); await consumer!.settle(); } };
}

describe("single-use shepherd batch grants", () => {
  test("the verifier cannot fall back to the general introspection credential", () => {
    const general = randomBytes(32).toString("hex");
    for (const value of [undefined, "", "x".repeat(31), "x".repeat(31)+" ", general, " "+general+" ", general+"\r\nunsafe"]) {
      const settings = { ...config, introspectSecret: general };
      const vars = { RELAYHISTORY_SELFHOST_SHEPHERD_SECRET: value };
      expect(() => shepherdVerifier(settings, vars)).toThrow("RELAYHISTORY_SELFHOST_SHEPHERD_SECRET");
    }
  });

  test("default off, fail closed on a flag typo, no other route or encoding", async () => {
    expect(() => selfhostIngestConfig({ RELAYHISTORY_SELFHOST_INGEST: "true", RELAYHISTORY_SELFHOST_SHEPHERD_BATCH: "yes" }))
      .toThrow("RELAYHISTORY_SELFHOST_SHEPHERD_BATCH");
    expect((await (await setup("off")).post()).status).toBe(401);
    const s = await setup("sync");
    for (const path of [route+"?other", "/v1/turns/batches"]) expect((await s.post(token(),s.body,{},path)).status).toBe(401);
    expect((await s.post(token(),s.body,{"content-encoding":"gzip"})).status).toBe(401);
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
      const verify = shepherdVerifier(config, env, (async () => response) as typeof fetch);
      await expect(verify(token())).rejects.toMatchObject({ status });
    }
  });

  test("canonical origin and workspace vocabulary match Control", async () => {
    const s = await setup("sync");
    s.verdict.aud = config.origin + "/";
    const verify = shepherdVerifier(config, env, (async () => Response.json(s.verdict)) as typeof fetch);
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

  test("concurrent grants reserve one attempt and never refresh its witness after a reset", async () => {
    const s = await setup("async");
    const grants = await Promise.all([s.post(), s.post(), s.post()]);
    expect(grants.map(r => r.status)).toEqual([202, 202, 202]);
    const { receiptId } = await grants[0]!.json() as { receiptId: string };
    const dir = receiptDir("96bulls", TENANT, origin_id, receiptId, true);
    const attempts = async () => (await s.store.list(objectKey(dir))).items.filter(i => String(i.key).startsWith(dir + "/a="));
    const before = await attempts();
    expect(before).toHaveLength(1);
    const reset = { epoch: "e".repeat(64), version: "1" };
    const begun = await beginPrivacyControl(s.store, "96bulls", TENANT, reset, Date.now());
    await settlePrivacyControl(s.store, "96bulls", TENANT, reset, begun, "applied");
    expect((await s.post()).status).toBe(202);
    expect(await attempts()).toEqual(before);
    await s.drain();
    expect(await admissionStatus(s.store, "96bulls", TENANT, origin_id, receiptId, { shepherd: true }))
      .toMatchObject({ state: "refused", code: "delivery_privacy_superseded" });
    expect((await s.post()).status).toBe(503);
    expect(s.notifications).toEqual([]);
  }, 30_000);

  test("one fresh-grant redrive reuses the original inbox and privacy witness after interruption or reset", async () => {
    for (const scenario of ["recover", "reset", "exhaust"]) {
      const s = await setup("async");
      const { receiptId } = await (await s.post()).json() as { receiptId: string };
      const dir = receiptDir("96bulls", TENANT, origin_id, receiptId, true);
      const original = (await s.store.list(objectKey(dir))).items;
      const attempt = original.find(i => String(i.key).startsWith(dir + "/a="))!;
      const dead = objectKey(deadLetterKey("96bulls", attempt.key));
      const get = s.store.getObject.bind(s.store);
      let failing = true;
      s.store.getObject = async (key, ...args) => {
        if (key === attempt.key && failing) throw new Error("temporary inbox outage");
        return get(key, ...args);
      };
      async function exhaust() {
        for (let i = 0; i < 4; i++) { s.advance(); await s.drain(); }
        expect(s.status().deadLetters).toBe(1);
        expect((await s.store.head(dead))!.size).toBeGreaterThan(0);
      }
      await exhaust();
      if (scenario === "reset") {
        const reset = { epoch: "e".repeat(64), version: "1" };
        const begun = await beginPrivacyControl(s.store, "96bulls", TENANT, reset, Date.now());
        await settlePrivacyControl(s.store, "96bulls", TENANT, reset, begun, "applied");
      }
      // Simulate interruption between reserving a redrive and releasing the marker.
      const put = s.store.put.bind(s.store);
      let releases = 0;
      s.store.put = async (key, body, options) => {
        if (key === dead && options?.ifMatch) {
          if (releases === 0) { releases++; throw new Error("interrupted CAS"); }
          const ack = await put(key, body, options);
          releases++;
          if (scenario === "recover") throw new Error("crash after CAS before notify");
          return ack;
        }
        return put(key, body, options);
      };
      expect((await s.post()).status).toBe(503);
      expect(releases).toBe(1);
      expect((await s.store.head(dead))!.size).toBeGreaterThan(0);
      const retries = await Promise.all([s.post(), s.post()]);
      // A lost notify must recover from the scanner alone. Only the CAS winner
      // can hit the simulated crash; its peer sees a released marker.
      expect(retries.map(r => r.status).sort()).toEqual(scenario === "recover" ? [202, 503] : [202, 202]);
      expect(releases).toBe(2);
      expect((await s.store.head(dead))!.size).toBe(0);
      const files = (await s.store.list(objectKey(dir))).items;
      expect(files.filter(i => !String(i.key).endsWith("/shepherd-redrive.json"))).toEqual(original);
      failing = scenario === "exhaust";
      if (failing) {
        await exhaust();
        const final = await s.store.head(dead);
        for (let i = 0; i < 2; i++) {
          const r = await s.post();
          expect(r.status).toBe(503);
          expect(r.headers.get(ADMISSION_HEADER)).toBeNull();
          s.advance();
          await s.drain();
          expect(await s.store.head(dead)).toEqual(final);
        }
        expect(releases).toBe(2);
        expect(s.notifications).toEqual([]);
        continue;
      }
      await s.drain();
      const status = await admissionStatus(s.store, "96bulls", TENANT, origin_id, receiptId, { shepherd: true });
      if (scenario === "reset") {
        expect(status).toMatchObject({ state: "refused", code: "delivery_privacy_superseded" });
        expect((await s.post()).status).toBe(503);
        expect(s.notifications).toEqual([]);
      } else {
        expect(status.state).toBe("admitted");
        expect((await s.post()).status).toBe(200);
        expect(s.notifications).toHaveLength(1);
      }
    }
  }, 60_000);

  test("interrupted reservation resumes only under the original privacy witness", async () => {
    for (const reset of [false, true]) {
      const s = await setup("async");
      const put = s.store.put.bind(s.store);
      let blocked = false;
      s.store.put = async (key, bytes, options) => {
        if (!blocked && String(key).includes("/a=")) {
          blocked = true;
          throw new Error("simulated failure between reservation and content");
        }
        return put(key, bytes, options);
      };
      expect((await s.post()).status).toBe(503);
      expect(blocked).toBe(true);
      if (reset) {
        const control = { epoch: "e".repeat(64), version: "1" };
        const begun = await beginPrivacyControl(s.store, "96bulls", TENANT, control, Date.now());
        await settlePrivacyControl(s.store, "96bulls", TENANT, control, begun, "applied");
      }
      expect((await s.post()).status).toBe(reset ? 503 : 202);
      await s.drain();
      expect((await s.post()).status).toBe(reset ? 503 : 200);
      expect(s.notifications).toHaveLength(reset ? 0 : 1);
    }
  }, 30_000);

  test("a buffered or staging consumer cannot publish replay evidence", async () => {
    const s = await setup("async");
    const { receiptId } = await (await s.post()).json() as { receiptId: string };
    const { value } = await pendingAdmissions(s.store, "96bulls", { nowMs: Date.now(), olderThanMs: 0 }).next();
    const ledger = new MemoryLedger();
    let claims = 0;
    ledger.claim = async () => { claims++; return { kind: "replay", receiptId }; };
    for (const mode of [{ acceptanceMode: "buffered" as const }, { acceptanceMode: "canonical" as const, inlineMaxSessions: 1 }]) {
      const action = await admitMessage({
        mode: "on", custodySource: "relayhistory", decompress: b => new Uint8Array(zstdDecompressSync(b)),
        deliver: { ...mode, ledger, target: { store: s.store, keyRoot: "96bulls" } },
      }, value, 1);
      expect(action).toMatchObject({ action: "retry", code: "shepherd_canonical_required" });
    }
    expect(claims).toBe(0);
    expect(await admissionStatus(s.store, "96bulls", TENANT, origin_id, receiptId, { shepherd: true })).toMatchObject({ state: "pending" });
    await s.drain();
    expect((await s.post()).status).toBe(200);
  }, 30_000);

  test("identical hosted and shepherd uploads have separate witnesses, keys and outcomes", async () => {
    const s = await setup("async");
    const prepared = await prepareDelivery(TENANT, JSON.parse(s.body).batch);
    const { receiptId } = prepared.receipt;
    const ordinary = receiptDir("96bulls", TENANT, origin_id, receiptId);
    const grant = receiptDir("96bulls", TENANT, origin_id, receiptId, true);
    const key = await enqueueAdmission({ store: s.store, keyRoot: "96bulls", enqueue: async () => {} },
      TENANT, prepared, Date.now(), 0);
    expect(key.startsWith(ordinary + "/a=")).toBe(true);
    // Same origin, record type and receipt. Only the internal writer chooses the marker.
    const decompress = (bytes: Uint8Array) => new Uint8Array(zstdDecompressSync(bytes));
    const raw = (await readInbox(s.store, key, decompress))!;
    expect((await decodeInbox("96bulls", key, raw))?.shepherd).toBeUndefined();
    await expect(decodeInbox("96bulls", key.replace(ordinary, grant), raw)).rejects.toThrow();
    // A hosted buffered consumer must still be able to settle ordinary work.
    const ledger = new MemoryLedger();
    ledger.claim = async () => ({ kind: "replay", receiptId });
    const action = await admitMessage({ mode: "on", custodySource: "relayhistory", decompress,
      deliver: { ledger, acceptanceMode: "buffered", target: { store: s.store, keyRoot: "96bulls" } },
    }, { v: 1, kind: "ingest-admission", key }, 1);
    expect(action).toMatchObject({ action: "ack", outcome: "admitted", code: "replay" });
    const status = () => admissionStatus(s.store, "96bulls", TENANT, origin_id, receiptId);
    expect(await status()).toEqual({ receiptId, state: "admitted" });
    expect(await admissionStatus(s.store, "96bulls", TENANT, origin_id, receiptId, { shepherd: true }))
      .toEqual({ receiptId, state: "pending" });
    // Even an ordinary outcome with a commit bit cannot settle the grant.
    await writeOutcome(s.store, ordinary, { v: 1, state: "admitted", committed: true, code: "replay", atMs: Date.now() });
    const response = await s.post();
    expect(response.status).toBe(202);
    expect(await response.json()).toEqual({ receiptId, state: "queued" });
    expect(await s.store.head(objectKey(ordinary + "/shepherd-witness.json"))).toBeUndefined();
    expect(await s.store.head(objectKey(grant + "/shepherd-witness.json"))).toBeDefined();
    const item = (await s.store.list(objectKey(grant))).items.find(i => String(i.key).startsWith(grant + "/a="))!;
    const grantKey = String(item.key);
    const signed = (await readInbox(s.store, grantKey, decompress))!;
    expect((await decodeInbox("96bulls", grantKey, signed))?.shepherd).toBe(true);
    await expect(decodeInbox("96bulls", grantKey.replace(grant, ordinary), signed)).rejects.toThrow();
    await writeOutcome(s.store, ordinary, { v: 1, state: "refused", code: "another_attempt", atMs: Date.now() });
    await s.drain();
    expect((await s.post()).status).toBe(200);
    expect(s.notifications).toHaveLength(1);
    expect(await status()).toEqual({ receiptId, state: "admitted" });
  }, 30_000);

  test("a mixed-version admitted marker cannot prove a commit", async () => {
    const s = await setup("async");
    const { receiptId } = await (await s.post()).json() as { receiptId: string };
    for (const code of ["accepted", "replay"]) {
      await writeOutcome(s.store, receiptDir("96bulls", TENANT, origin_id, receiptId, true),
        { v: 1, state: "admitted", code, atMs: Date.now() });
      // A shepherd receipt never supplies an ordinary status.
      expect(await admissionStatus(s.store, "96bulls", TENANT, origin_id, receiptId)).toEqual({ receiptId, state: "pending" });
      const response = await s.post();
      expect(response.status).toBe(503);
      expect(response.headers.get(ADMISSION_HEADER)).toBeNull();
    }
    await s.drain();
    expect((await s.post()).status).toBe(200);
  });

  test("a mixed log consumer cannot append the shepherd inbox or report success", async () => {
    const s = await setup("async");
    const { receiptId } = await (await s.post()).json() as { receiptId: string };
    const keys = logKeys("96bulls", TENANT, origin_id);
    await enableLogMode(s.store, keys, null, { writer: "operator" });
    let consumer: SelfhostAdmissionConsumer | undefined;
    const settings = { keyRoot: "96bulls", maxPerUser: 4, maxPerOrg: 32, ledger: "s3" as const,
      ledgerLogCommit: "on" as const, admission: { mode: "drain" as const, concurrency: 1, scanIntervalMs: 15000, maxAttempts: 3 } };
    const parts = { store: s.store, run: async () => ({ rows: [] }), verify: async () => { throw new Error("unexpected auth"); },
      ready: async () => true, close: async () => {} };
    expect(() => selfhostIngestRuntime({ ...settings, shepherdBatch: true }, parts)).toThrow("refuses INGEST_LEDGER_LOG_COMMIT=on");
    let clock = Date.now();
    const alerts: unknown[] = [];
    const replica = selfhostIngestRuntime(settings, parts, {
      startConsumer: false, nowMs: () => clock, onConsumer: c => { consumer = c; },
      log: { info: () => {}, error: () => {}, warn: (message, fields) => {
        if (message === "shepherd admission deferred") alerts.push(fields);
      } },
    });
    close.push(() => replica.close());
    // Both replicas must wait past maxAttempts without burning a retry.
    for (let i = 0; i < 5; i++) {
      clock += 120_000;
      s.advance();
      await consumer!.scan();
      await consumer!.settle();
      await s.drain();
      expect(consumer!.status()).toMatchObject({ backlog: 1, deadLetters: 0 });
      expect(s.status()).toMatchObject({ backlog: 1, deadLetters: 0 });
    }
    expect(alerts).toHaveLength(1);
    expect(alerts[0]).toMatchObject({ route: "ingest.shepherd_admission_deferred", error_code: "ledger_stream_log_mode" });
    expect(await s.store.head(objectKey(keys.entry(1)))).toBeUndefined();
    expect(await admissionStatus(s.store, "96bulls", TENANT, origin_id, receiptId, { shepherd: true })).toEqual({ receiptId, state: "pending" });
    expect(s.notifications).toEqual([]);
    expect((await s.post()).status).toBe(202);
    // Operator rollback of an empty log. No producer retry or redrive required.
    await s.store.put(objectKey(keys.closed), new TextEncoder().encode(JSON.stringify({ v: 1, closedAtHead: 0 })),
      { ifNoneMatch: true, contentType: "application/json" });
    s.advance();
    await s.drain();
    expect(s.status()).toMatchObject({ backlog: 0, deadLetters: 0 });
    expect((await s.post()).status).toBe(200);
  }, 30_000);

  test("synchronous S3 admission also refuses an already open shepherd log", async () => {
    const s = await setup("sync");
    await enableLogMode(s.store, logKeys("96bulls", TENANT, origin_id), null, { writer: "operator" });
    expect((await s.post()).status).toBe(503);
    expect(s.notifications).toEqual([]);
  });

  test("one attempt refused while another is pending cannot produce a terminal refusal", async () => {
    const s = await setup("async");
    const pending = await s.post();
    expect(pending.status).toBe(202);
    const {receiptId} = await pending.json() as {receiptId:string};
    await writeOutcome(s.store,receiptDir("96bulls",TENANT,origin_id,receiptId,true),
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
