import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startReceiver } from "../server.ts";
import { config } from "./fixtures.ts";
import { nativeRun, target as parseTarget, verifyTarget } from "../delivery-client.ts";

// Kernel directory ownership is Linux-only; never bypass it on native macOS.
const transportTest = process.platform === "linux" ? test : test.skip;

transportTest("real customer CLI and two isolated native stdio plugins deliver through actual UDS without credential files", async () => {
  const base = mkdtempSync(join(tmpdir(), "sas-native-client-")), control = join(base, "control"), lease = join(base, "lease");
  mkdirSync(control, { mode: 0o700 }); mkdirSync(lease, { mode: 0o750 });
  const server = await startReceiver(config, { control, lease });
  const uid = "33333333-3333-4333-8333-333333333333", image = "registry.example/services@sha256:" + "a".repeat(64);
  const target = { schema: "azure-sas-delivery-target/v1", context: "synthetic", namespace: "synthetic", namespaceUid: uid, deployment: "reader", deploymentUid: uid, replicaSet: "reader-1", replicaSetUid: uid, pod: "reader-1-one", image, runtimeImageDigest: "sha256:" + "b".repeat(64), profile: config };
  const publicTarget = join(base, "target.json"), kubectl = join(base, "fake-kubectl"), issuer = join(base, "fake-issuer");
  writeFileSync(publicTarget, JSON.stringify(target), { mode: 0o600 });
  // Fixed fake paths only, no normal kube/CLI credentials or provider calls.
  const serverModule = new URL("../server.ts", import.meta.url).pathname;
  const envelopeModule = new URL("../envelope.ts", import.meta.url).pathname;
  const fixtureModule = new URL("./fixtures.ts", import.meta.url).pathname;
  writeFileSync(kubectl, `#!${process.execPath}\nimport {controlRequest} from ${JSON.stringify(serverModule)};import {appendFileSync} from 'node:fs';
const a=process.argv.slice(2),t=${JSON.stringify(target)},u=${JSON.stringify(uid)};
appendFileSync(${JSON.stringify(join(base, "public-stages"))},JSON.stringify({kind:a.includes('exec')?'exec':a[a.indexOf('get')+1]})+'\\n');
if(a.includes('exec')){console.log(JSON.stringify(await controlRequest(JSON.parse(await Bun.stdin.text()),${JSON.stringify(control)})));}
else { const k=a[a.indexOf('get')+1],n=a[a.indexOf('get')+2];let v={kind:({namespace:'Namespace',deployment:'Deployment',replicaset:'ReplicaSet',pod:'Pod'})[k],metadata:{name:n,uid:u,namespace:t.namespace,ownerReferences:[{controller:true,kind:k==='pod'?'ReplicaSet':'Deployment',name:k==='pod'?t.replicaSet:t.deployment,uid:u}]}};
if(k==='pod'){v.metadata.uid=t.profile.uid;v.spec={initContainers:[{name:'azure-sas-receiver',image:t.image}]};v.status={initContainerStatuses:[{name:'azure-sas-receiver',imageID:'registry.example/services@'+t.runtimeImageDigest,state:{running:{}}}]};}console.log(JSON.stringify(v));}`, { mode: 0o700 });
  writeFileSync(issuer, `#!${process.execPath}\nimport {seal} from ${JSON.stringify(envelopeModule)};import {credential} from ${JSON.stringify(fixtureModule)};
const r=JSON.parse(await Bun.stdin.text()),v=credential(Date.now());console.log(JSON.stringify({schema:'azure-sas-issuer-response/v1',requestId:r.requestId,expiration:v.expiration,envelope:seal(JSON.stringify(v),r.publicKey,r.requestId)}));`, { mode: 0o700 });
  try {
    verifyTarget(parseTarget(target), kubectl, nativeRun);
    const file = new URL("../delivery-client.ts", import.meta.url).pathname;
    const proc = Bun.spawn([process.execPath, file, "--target", publicTarget, "--issuer", issuer, "--kubectl", kubectl],
      { cwd: base, env: { PATH: "/usr/bin:/bin", HOME: base, TMPDIR: base }, stdout: "pipe", stderr: "pipe" });
    const timeout = setTimeout(() => proc.kill("SIGKILL"), 10000);
    const [code, out, err] = await Promise.all([proc.exited, new Response(proc.stdout).text(), new Response(proc.stderr).text()]); clearTimeout(timeout);
    const stages = readFileSync(join(base, "public-stages"), "utf8");
    expect({ code, err, stages: code === 0 ? "" : stages }).toEqual({ code: 0, err: "", stages: "" });
    const receipt = JSON.parse(out); expect(receipt.accepted).toBe(true); expect(receipt.podUid).toBe(config.uid);
    expect(out).not.toContain("sasToken"); expect(out).not.toContain("sig=");
    expect(readFileSync(publicTarget, "utf8")).toBe(JSON.stringify(target));
  } finally { await server.close(); rmSync(base, { recursive: true, force: true }); }
}, 12000);
