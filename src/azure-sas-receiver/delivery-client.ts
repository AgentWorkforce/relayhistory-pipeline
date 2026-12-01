/** Customer-owned native delivery. Provider acquisition is an explicit issuer
 * plugin; nothing here creates identities, grants, Secrets or workload tokens. */
import { randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import { lstatSync, readFileSync } from "node:fs";
import { isAbsolute } from "node:path";
import { pathToFileURL } from "node:url";
import { envelope, exact, need, profile, record, strictJson, applicationLeaseTimestamp, type Profile } from "./protocol.ts";

type Target = {
  schema: "azure-sas-delivery-target/v1"; context: string; namespace: string; namespaceUid: string;
  deployment: string; deploymentUid: string; replicaSet: string; replicaSetUid: string; pod: string;
  image: string; runtimeImageDigest: string; profile: Profile;
};
const DNS = /^[a-z0-9](?:[-a-z0-9.]{0,251}[a-z0-9])?$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export function target(value: unknown): Target {
  const t = exact(structuredClone(value), ["schema", "context", "namespace", "namespaceUid", "deployment", "deploymentUid", "replicaSet", "replicaSetUid", "pod", "image", "runtimeImageDigest", "profile"]);
  need(t.schema === "azure-sas-delivery-target/v1" && typeof t.context === "string" && /^[A-Za-z0-9._:/@-]{1,128}$/.test(t.context));
  for (const key of ["namespace", "deployment", "replicaSet", "pod"] as const) need(typeof t[key] === "string" && DNS.test(t[key]));
  for (const key of ["namespaceUid", "deploymentUid", "replicaSetUid"] as const) need(typeof t[key] === "string" && UUID.test(t[key]));
  need(typeof t.image === "string" && /^[a-z0-9][a-z0-9._:/-]*@sha256:[a-f0-9]{64}$/.test(t.image));
  need(typeof t.runtimeImageDigest === "string" && /^sha256:[a-f0-9]{64}$/.test(t.runtimeImageDigest));
  t.profile = Object.freeze(profile(t.profile)); return Object.freeze(t) as Target;
}
export type Run = (binary: string, args: string[], input?: unknown, timeoutMs?: number) => unknown;
/** Subprocess output is bounded and never forwarded on error, even from kubectl
 * credential plugins or an issuer. No credential environment enters the Pod. */
export const nativeRun: Run = (binary, args, input, timeoutMs = 25000) => {
  need(isAbsolute(binary));
  need(Number.isInteger(timeoutMs) && timeoutMs > 0 && timeoutMs <= 25000);
  const r = spawnSync(binary, args, { input: input === undefined ? undefined : JSON.stringify(input),
    timeout: timeoutMs, killSignal: "SIGKILL", maxBuffer: 1048576,
    stdio: ["pipe", "pipe", "pipe"], env: process.env });
  need(!r.error && r.status === 0 && r.stdout.length <= 1048576);
  // Pod specs can exceed the control frame bound. Still strict JSON/UTF8 with
  // a separate fixed public metadata bound, parsed below by publicJson.
  if (input === undefined) return publicJson(r.stdout);
  return strictJson(r.stdout);
};
function publicJson(raw: Buffer): unknown {
  need(raw.length > 0 && raw.length <= 1048576);
  return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(raw));
}
function object(value: unknown, kind: string, name: string, uid: string, ns?: string) {
  const o = record(value), m = record(o.metadata);
  need(o.kind === kind && m.name === name && m.uid === uid && !m.deletionTimestamp);
  if (ns) need(m.namespace === ns); return o;
}
function owner(value: unknown, kind: string, name: string, uid: string) {
  const refs = record(value).ownerReferences; need(Array.isArray(refs));
  const controlling = refs.filter(r => record(r).controller === true);
  need(controlling.length === 1 && record(controlling[0]).kind === kind && record(controlling[0]).name === name && record(controlling[0]).uid === uid);
}
/** Re-read scope before every exec; a changed/recreated Pod is never followed. */
export function verifyTarget(input: Target, kubectl: string, run: Run): void {
  const t = target(input);
  const get = (kind: string, name: string) => run(kubectl,
    ["--context", t.context, "--insecure-skip-tls-verify=false", "--v=0", "--request-timeout=10s", "-n", t.namespace, "get", kind, name, "-o", "json"]);
  object(get("namespace", t.namespace), "Namespace", t.namespace, t.namespaceUid);
  object(get("deployment", t.deployment), "Deployment", t.deployment, t.deploymentUid, t.namespace);
  const rs = object(get("replicaset", t.replicaSet), "ReplicaSet", t.replicaSet, t.replicaSetUid, t.namespace);
  owner(rs.metadata, "Deployment", t.deployment, t.deploymentUid);
  const pod = object(get("pod", t.pod), "Pod", t.pod, t.profile.uid, t.namespace);
  owner(pod.metadata, "ReplicaSet", t.replicaSet, t.replicaSetUid);
  const spec = record(pod.spec), status = record(pod.status);
  const all = [...(Array.isArray(spec.containers) ? spec.containers : []), ...(Array.isArray(spec.initContainers) ? spec.initContainers : [])].filter(c => record(c).name === "azure-sas-receiver");
  need(all.length === 1 && record(all[0]).image === t.image);
  const statuses = [...(Array.isArray(status.containerStatuses) ? status.containerStatuses : []), ...(Array.isArray(status.initContainerStatuses) ? status.initContainerStatuses : [])].filter(c => record(c).name === "azure-sas-receiver");
  need(statuses.length === 1); const s = record(statuses[0]);
  need(record(s.state).running && typeof s.imageID === "string"
    && s.imageID.replace(/^(?:docker-pullable|docker|containerd):\/\//, "").split("@").at(-1) === t.runtimeImageDigest);
}
export function issuerRequest(input: Target, requestId: string, publicKey: unknown, deadline: number) {
  const t = target(input);
  need(UUID.test(requestId) && Number.isSafeInteger(deadline));
  need(typeof publicKey === "string" && Buffer.from(publicKey, "base64").length === 32 && Buffer.from(publicKey, "base64").toString("base64") === publicKey);
  return { schema: "azure-sas-issuer-request/v1", requestId, publicKey, deadline, profile: t.profile };
}
function receiverStatus(value: unknown, t: Target) {
  const s = exact(value, ["schema", "uid", "subscriptionId", "account", "container", "permissions", "maxMinutes", "pending", "requestId", "expiresAt", "ready"]);
  need(s.schema === "azure-sas-receiver-status/v1" && Object.entries(t.profile).every(([k, v]) => s[k] === v));
  need(typeof s.pending === "boolean" && typeof s.ready === "boolean");
  need(s.requestId === null || typeof s.requestId === "string" && /^[A-Za-z0-9_-]{1,128}$/.test(s.requestId));
  need(s.expiresAt === null || applicationLeaseTimestamp(s.expiresAt) > 0); need(!s.ready || s.requestId !== null && s.expiresAt !== null); return s;
}
export function inspect(input: Target, kubectl: string, run: Run = nativeRun) {
  const t = target(input);
  verifyTarget(t, kubectl, run);
  return receiverStatus(run(kubectl, ["--context", t.context, "--insecure-skip-tls-verify=false", "--v=0", "--request-timeout=10s", "-n", t.namespace,
    "exec", "-i", t.pod, "-c", "azure-sas-receiver", "--", "/entrypoint.sh", "submit"], { op: "status", uid: t.profile.uid }), t);
}
export function rotate(input: Target, binaries: { kubectl: string; issuer: string }, run: Run = nativeRun, now = Date.now, remainingMs = 60000, mono = () => performance.now()) {
  const t = target(input);
  const commands = Object.freeze(structuredClone(binaries));
  need(isAbsolute(commands.kubectl) && isAbsolute(commands.issuer));
  need(Number.isInteger(remainingMs) && remainingMs > 0 && remainingMs <= 60000);
  const deadline = now() + remainingMs, monotonicEnd = mono() + remainingMs;
  const remaining = () => Math.floor(Math.min(deadline - now(), monotonicEnd - mono()));
  const boundedRun: Run = (binary, args, input) => {
    need(remaining() > 0); const result = run(binary, args, input, Math.min(25000, remaining()));
    need(remaining() > 0); return result;
  };
  const control = (frame: unknown) => {
    need(remaining() > 0); verifyTarget(t, commands.kubectl, boundedRun);
    return boundedRun(commands.kubectl, ["--context", t.context, "--insecure-skip-tls-verify=false", "--v=0", "--request-timeout=10s", "-n", t.namespace,
      "exec", "-i", t.pod, "-c", "azure-sas-receiver", "--", "/entrypoint.sh", "submit"], frame);
  };
  need(receiverStatus(control({ op: "status", uid: t.profile.uid }), t).pending === false);
  const prepared = exact(control({ op: "prepare", uid: t.profile.uid, deadline }), ["uid", "publicKey", "deadline"]);
  need(prepared.uid === t.profile.uid && prepared.deadline === deadline);
  const requestId = randomUUID();
  const bound = exact(control({ op: "bind", uid: t.profile.uid, publicKey: prepared.publicKey, requestId }), ["bound"]);
  need(bound.bound === true);
  const response = exact(boundedRun(commands.issuer, [], issuerRequest(t, requestId, prepared.publicKey, deadline)),
    ["schema", "requestId", "expiration", "envelope"]);
  need(response.schema === "azure-sas-issuer-response/v1" && response.requestId === requestId);
  need(applicationLeaseTimestamp(response.expiration) > now() + 30000 && applicationLeaseTimestamp(response.expiration) <= now() + t.profile.maxMinutes * 60000);
  envelope(response.envelope); need(remaining() > 0);
  // A thrown/unknown delivery ACK is returned to the operator as a failure.
  // There is no automatic retry or new challenge in this rotate invocation.
  const delivered = exact(control({ op: "deliver", uid: t.profile.uid, publicKey: prepared.publicKey, requestId, envelope: response.envelope }), ["accepted"]);
  need(delivered.accepted === true);
  const status = receiverStatus(control({ op: "status", uid: t.profile.uid }), t);
  need(status.requestId === requestId && status.expiresAt === response.expiration && status.ready === true);
  return { schema: "azure-sas-delivery-receipt/v1", podUid: t.profile.uid, requestId, expiration: response.expiration, accepted: true };
}
async function main() {
  const argv = process.argv.slice(2); need(argv.length === 6 || argv.length === 8);
  const args = new Map<string, string>();
  for (let i = 0; i < argv.length; i += 2) { need(["--target", "--issuer", "--kubectl", "--renew-for-seconds", "--mode"].includes(argv[i]!) && !args.has(argv[i]!)); args.set(argv[i]!, argv[i + 1]!); }
  const path = args.get("--target")!, issuer = args.get("--issuer")!, kubectl = args.get("--kubectl")!;
  need([path, issuer, kubectl].every(x => x && isAbsolute(x)));
  const stat = lstatSync(path); need(stat.isFile() && stat.size > 0 && stat.size <= 32768 && !(stat.mode & 0o022));
  const t = target(strictJson(readFileSync(path)));
  const mode = args.get("--mode"); need(mode === undefined || mode === "inspect");
  if (mode === "inspect") { need(!args.has("--renew-for-seconds")); console.log(JSON.stringify(inspect(t, kubectl))); return; }
  const duration = args.get("--renew-for-seconds");
  need(duration === undefined || /^\d{2,4}$/.test(duration) && Number(duration) >= 60 && Number(duration) <= 3600);
  const end = performance.now() + Number(duration ?? "0") * 1000;
  for (;;) {
    const left = duration === undefined ? 60000 : Math.min(60000, Math.floor(end - performance.now()));
    need(left > 0);
    const receipt = rotate(t, { issuer, kubectl }, nativeRun, Date.now, left); console.log(JSON.stringify(receipt));
    if (duration === undefined) return;
    const wait = Math.max(1000, applicationLeaseTimestamp(receipt.expiration) - Date.now() - 360000);
    if (performance.now() + wait >= end) return;
    await new Promise(r => setTimeout(r, wait)); need(performance.now() < end);
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(() => { console.error("azure_sas_delivery_failed_reconcile_before_retry"); process.exit(1); });
}
