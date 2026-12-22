import { afterEach, describe, expect, test } from "bun:test";
import { createHash, randomBytes } from "node:crypto";
import type { AddressInfo } from "node:net";
import { MANIFEST_ADVANCED_CHANNEL, MANIFEST_ADVANCED_SQL } from "../../shared/manifest-advance.ts";
import { objectKey } from "../../shared/vendor.ts";
import { ADMISSION_HEADER, ADMISSION_QUEUED } from "../async-admission.ts";
import { fenceAuthorityKey } from "../ledger-s3.ts";
import type { SelfhostAdmissionConsumer } from "../selfhost-admission.ts";
import { selfhostIngestHttpServer, selfhostIngestRuntime } from "../selfhost-server.ts";
import { selfhostIngestConfig } from "../selfhost-config.ts";
import { shepherdVerifier } from "../shepherd-batch.ts";
import { TENANT, batch, record, scratchStore } from "./support.ts";

const close: Array<() => unknown> = [];
afterEach(async () => { for (const cleanup of close.splice(0).reverse()) await cleanup(); });
const config = { origin: "https://history.example.test", introspectUrl: "https://control.example.test", introspectSecret: "test-only" };
const route = "/v1/delivery/batches";
const token = () => "sh_hb_" + randomBytes(32).toString("base64url");
const origin_id = "relay-events:chatgpt";
const admission = JSON.stringify({version: 1, state: "admitted"});
const digest = (text: string) => createHash("sha256").update(text).digest("hex");

async function setup(mode: "sync" | "async" | "off") {
  const { store, done } = scratchStore();
  close.push(done);
  await store.put(objectKey(fenceAuthorityKey("96bulls")), new TextEncoder().encode(JSON.stringify({
    v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete", controlMirror: "on",
    rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: Date.now(),
  })), { contentType: "application/json" });
  const item = record({ record_id: "chatgpt:one", source: "chatgpt", origin_id, session_id: "chatgpt-" + "1".repeat(64) });
  const body = JSON.stringify({ protocolVersion: 1, batch: await batch([item], { origin_id }) });
  const notifications: unknown[] = [];
  let consumer: SelfhostAdmissionConsumer | undefined;
  const runtime = selfhostIngestRuntime({
    keyRoot: "96bulls", maxPerUser: 4, maxPerOrg: 32, ledger: "s3",
    ...(mode === "async" ? { admission: {mode, concurrency: 1, scanIntervalMs: 15000, maxAttempts: 3} } : {}),
  }, {
    // A successful commit should emit only the sealed live-index hint.
    hintSeal: { seal: async key => key.endsWith("/manifest.json") ? "sealed-key" : "unexpected-key" },
    run: async (text, args) => { notifications.push([text, args]); return { rows: [] }; },
    store, verify: async () => { throw new Error("unexpected fallback"); },
    ready: async () => true, close: async () => {},
  }, {startConsumer: false, onConsumer: c => { consumer = c; }});
  close.push(() => runtime.close());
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
  const server = selfhostIngestHttpServer(runtime, mode === "off" ? undefined : shepherdVerifier(config, {}, send as typeof fetch));
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  close.push(() => { server.closeAllConnections(); server.close(); });
  const root = "http://127.0.0.1:" + (server.address() as AddressInfo).port;
  const post = (key = token(), text = body, headers: Record<string,string> = {}, path = route) => fetch(root+path, {
    method:"POST", body:text, headers: { authorization:"Bearer "+key, "content-type":"application/json",
      "x-agent-relay-capture-policy-revision":"1", ...headers },
  });
  return { body, post, verdict, used, notifications, drain: async () => { await consumer!.scan(); await consumer!.settle(); } };
}

describe("single-use shepherd batch grants", () => {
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
    expect((await s.post(token(),s.body.replace("chatgpt:one","chatgpt:two"))).status).toBe(401);
    expect((await s.post(token(),s.body+" ")).status).toBe(401);
    expect((await s.post(token(),s.body,{"x-agent-relay-capture-policy-revision":"0"})).status).toBe(409);
    expect(s.notifications).toEqual([]);
    const one = token();
    const r = await s.post(one);
    expect(r.status).toBe(200);
    expect(r.headers.get(ADMISSION_HEADER)).toBe(admission);
    expect(await r.json()).toMatchObject({protocolVersion:1, acceptedRevisionIds:["chatgpt:one:r1"],unsupportedRevisionIds:[],acceptanceLevel:"durable"});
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
      const verify = shepherdVerifier(config, {}, (async () => response) as typeof fetch);
      await expect(verify(token())).rejects.toMatchObject({ status });
    }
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
    expect(await retried.json()).toMatchObject({receiptId:queued.receiptId,protocolVersion:1,unsupportedRevisionIds:[],acceptedRevisionIds:["chatgpt:one:r1"],acceptanceLevel:"durable"});
  });
});
