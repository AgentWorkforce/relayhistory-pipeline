import { expect, test } from "bun:test";
import { seal } from "../envelope.ts";
import { ReceiverState, type Profile } from "../protocol.ts";
import { rotate, target, verifyTarget, type Run } from "../delivery-client.ts";

const cfg: Profile = { uid: "11111111-1111-4111-8111-111111111111", subscriptionId: "22222222-2222-4222-8222-222222222222", account: "syntheticaccount", container: "sessions", permissions: "rl", maxMinutes: 15 };
const uid = "33333333-3333-4333-8333-333333333333", image = "registry.example/services@sha256:" + "a".repeat(64);
const t = target({ schema: "azure-sas-delivery-target/v1", context: "synthetic", namespace: "synthetic", namespaceUid: uid, deployment: "reader", deploymentUid: uid, replicaSet: "reader-1", replicaSetUid: uid, pod: "reader-1-one", image, runtimeImageDigest: "sha256:" + "b".repeat(64), profile: cfg });
function fixture(mutate: (kind: string, value: Record<string, unknown>) => void = () => {}, loseAck = false) {
  const state = new ReceiverState(cfg), calls: { binary: string; args: string[]; input?: unknown }[] = [];
  const run: Run = (binary, args, input) => {
    calls.push({ binary, args, input });
    if (binary === "/issuer") {
      const r = input as { requestId: string; publicKey: string; profile: Profile; deadline: number };
      expect(r.profile).toEqual(cfg); expect(r.deadline).toBeGreaterThan(Date.now());
      const expiration = new Date(Date.now() + 899000).toISOString();
      const sasToken = new URLSearchParams({ sp: cfg.permissions, st: new Date(Date.now() - 60000).toISOString(), se: expiration, spr: "https", sv: "2023-11-03", sr: "c", skoid: uid, sktid: uid, skt: new Date(Date.now() - 60000).toISOString(), ske: new Date(Date.now() + 3600000).toISOString(), sks: "b", skv: "2023-11-03", sig: Buffer.alloc(32, 5).toString("base64") }).toString();
      return { schema: "azure-sas-issuer-response/v1", requestId: r.requestId, expiration,
        envelope: seal(JSON.stringify({ provider: "azure", subscriptionId: cfg.subscriptionId, account: cfg.account, container: cfg.container, permissions: cfg.permissions, expiration, sasToken }), r.publicKey, r.requestId) };
    }
    if (args.includes("exec")) {
      const result = state.command(input);
      if (loseAck && (input as { op: string }).op === "deliver") throw new Error("synthetic unknown ack");
      return result;
    }
    const kind = args[args.indexOf("get") + 1]!, name = args[args.indexOf("get") + 2]!;
    const metadata = { name, uid, namespace: t.namespace, ownerReferences: [{ controller: true, kind: kind === "pod" ? "ReplicaSet" : "Deployment", name: kind === "pod" ? t.replicaSet : t.deployment, uid }] };
    const value: Record<string, unknown> = { kind: ({ namespace: "Namespace", deployment: "Deployment", replicaset: "ReplicaSet", pod: "Pod" })[kind], metadata };
    if (kind === "pod") { metadata.uid = cfg.uid; value.spec = { initContainers: [{ name: "azure-sas-receiver", image }] }; value.status = { initContainerStatuses: [{ name: "azure-sas-receiver", imageID: "registry.example/services@" + t.runtimeImageDigest, state: { running: {} } }] }; }
    mutate(kind, value); return value;
  };
  return { run, calls, state };
}
test("real crypto/state through native client interface emits public receipt and only encrypted delivery", () => {
  const f = fixture(), receipt = rotate(t, { kubectl: "/kubectl", issuer: "/issuer" }, f.run);
  expect(receipt.accepted).toBe(true); expect(receipt.podUid).toBe(cfg.uid);
  const inputs = f.calls.filter(c => c.binary === "/kubectl").map(c => c.input);
  expect(JSON.stringify(inputs)).not.toContain("sasToken"); expect(JSON.stringify(inputs)).not.toContain("sig=");
  expect(f.calls.filter(c => c.binary === "/issuer")).toHaveLength(1);
});
test("recreated Pod, owner mismatch, runtime image drift and foreign target refuse before issuer", () => {
  for (const mutation of [
    (kind: string, v: Record<string, unknown>) => { if (kind === "pod") (v.metadata as Record<string, unknown>).uid = uid; },
    (kind: string, v: Record<string, unknown>) => { if (kind === "replicaset") (v.metadata as Record<string, unknown>).ownerReferences = []; },
    (kind: string, v: Record<string, unknown>) => { if (kind === "pod") v.status = { initContainerStatuses: [] }; },
  ]) {
    const f = fixture(mutation); expect(() => rotate(t, { kubectl: "/kubectl", issuer: "/issuer" }, f.run)).toThrow();
    expect(f.calls.some(c => c.binary === "/issuer" || c.args.includes("exec"))).toBe(false);
  }
  expect(() => target({ ...t, image: "registry.example/services:latest" })).toThrow();
  expect(() => target({ ...t, arbitraryProvider: "cloud" })).toThrow();
});
test("unknown installation ACK is not retried and public status can reconcile actual acceptance", () => {
  const f = fixture(undefined, true); expect(() => rotate(t, { kubectl: "/kubectl", issuer: "/issuer" }, f.run)).toThrow();
  expect(f.calls.filter(c => (c.input as { op?: string } | undefined)?.op === "deliver")).toHaveLength(1);
  expect(f.calls.filter(c => (c.input as { op?: string } | undefined)?.op === "prepare")).toHaveLength(1);
  expect(f.state.status().ready).toBe(true);
});
test("absolute handoff deadline is enforced between actual scope reads", () => {
  const f = fixture(); let now = Date.now(); const run: Run = (...args) => { now += 61000; return f.run(...args); };
  expect(() => rotate(t, { kubectl: "/kubectl", issuer: "/issuer" }, run, () => now)).toThrow();
  expect(f.calls.some(c => c.binary === "/issuer" || c.args.includes("exec"))).toBe(false);
});
test("target is deeply snapshotted and re-entrant dependencies cannot redirect admitted scope", () => {
  const supplied = structuredClone(t), admitted = target(supplied);
  supplied.profile.account = "foreignaccount"; supplied.namespace = "foreign";
  expect(admitted.profile.account).toBe(cfg.account); expect(admitted.namespace).toBe(t.namespace);
  expect(Object.isFrozen(admitted.profile)).toBe(true);
  const mutable = structuredClone(t), f = fixture(), binaries = { kubectl: "/kubectl", issuer: "/issuer" }; let changed = false;
  const run: Run = (...args) => {
    if (!changed) { changed = true; mutable.profile.account = "foreignaccount"; mutable.namespace = "foreign"; mutable.pod = "foreign"; binaries.issuer = "/foreign"; binaries.kubectl = "/foreign"; }
    return f.run(...args);
  };
  expect(rotate(mutable, binaries, run).accepted).toBe(true);
  expect(f.calls.every(c => !c.args.includes("foreign"))).toBe(true);
  expect(f.calls.every(c => c.binary !== "/foreign")).toBe(true);
});
test("unsupported issuer and status expiry precision refuse before DELIVER", () => {
  for (const digits of [4, 7]) for (const stage of ["issuer", "status"]) {
    const f = fixture(); const run: Run = (...args) => {
      const v = f.run(...args) as Record<string, unknown>;
      const expiry = new Date(Date.now() + 600000).toISOString().replace(/(\.\d{3})Z$/, (_s, x: string) => x + "0".repeat(digits - 3) + "Z");
      if (stage === "issuer" && args[0] === "/issuer") return { ...v, expiration: expiry };
      if (stage === "status" && (args[2] as { op?: string } | undefined)?.op === "status") return { ...v, expiresAt: expiry };
      return v;
    };
    expect(() => rotate(t, { kubectl: "/kubectl", issuer: "/issuer" }, run)).toThrow();
    expect(f.calls.some(c => (c.input as { op?: string } | undefined)?.op === "deliver")).toBe(false);
    if (stage === "status") expect(f.calls.some(c => c.binary === "/issuer")).toBe(false);
  }
});
