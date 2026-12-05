/** Native stdio fixture only. Both provider dependencies are explicit fakes;
 * no Azure CLI, Kubernetes client, real token, cache or network is used. */
import { appendFileSync, readFileSync } from "node:fs";
import { issueNativeAzureSas, type NativeIssuerPolicy } from "../../native-issuer.ts";
import { bounded, controlRequest } from "../../server.ts";
import { strictJson, type Profile } from "../../protocol.ts";

interface Fixture {
  scenario: "valid" | "wrong-identity" | "fetch-failure";
  trace: string; control: string;
  policy: NativeIssuerPolicy;
  target: { namespace: string; namespaceUid: string; deployment: string; deploymentUid: string;
    replicaSet: string; replicaSetUid: string; pod: string; image: string; runtimeImageDigest: string; profile: Profile };
}
async function main() {
  const mode = process.argv[2], file = process.argv[3];
  if (!file || !["kubectl", "issuer"].includes(mode!)) throw new Error("synthetic fixture invocation");
  const f = JSON.parse(readFileSync(file, "utf8")) as Fixture, t = f.target;
  const log = (event: Record<string, string>) => appendFileSync(f.trace, JSON.stringify(event) + "\n");
  if (mode === "issuer") {
    const request = strictJson(await bounded(process.stdin));
    const result = await issueNativeAzureSas(request, f.policy, {
      getToken: async (subscription, timeout) => {
        log({ kind: "fake-token-acquisition" });
        if (subscription !== f.policy.subscriptionId || timeout <= 0 || timeout > 10000) throw new Error("synthetic token scope");
        const claims = { oid: f.scenario === "wrong-identity" ? t.profile.uid : f.policy.principalId,
          tid: f.policy.tenantId, aud: "https://storage.azure.com/", exp: Math.floor(Date.now() / 1000) + 3600 };
        return ["e30", Buffer.from(JSON.stringify(claims)).toString("base64url"), "synthetic"].join(".");
      },
      fetch: Object.assign(async (url: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
        log({ kind: "fake-delegation-fetch" });
        if (url !== `https://${t.profile.account}.blob.core.windows.net/?restype=service&comp=userdelegationkey`
          || init?.method !== "POST" || init.redirect !== "error") throw new Error("synthetic delegation scope");
        if (f.scenario === "fetch-failure") return new Response("synthetic denied", { status: 403 });
        const body = String(init.body), start = body.match(/<Start>([^<]+)<\/Start>/)?.[1], expiry = body.match(/<Expiry>([^<]+)<\/Expiry>/)?.[1];
        if (!start || !expiry) throw new Error("synthetic body");
        return new Response(`<UserDelegationKey><SignedOid>${f.policy.principalId}</SignedOid><SignedTid>${f.policy.tenantId}</SignedTid><SignedStart>${start}</SignedStart><SignedExpiry>${expiry}</SignedExpiry><SignedService>b</SignedService><SignedVersion>2023-11-03</SignedVersion><Value>${Buffer.alloc(64, 5).toString("base64")}</Value></UserDelegationKey>`);
      }, { preconnect() { throw new Error("unexpected synthetic preconnect"); } }),
    });
    console.log(JSON.stringify(result)); return;
  }
  const args = process.argv.slice(4);
  if (args.includes("exec")) {
    const frame = strictJson(await bounded(process.stdin)) as { op: string };
    log({ kind: "control", op: frame.op });
    console.log(JSON.stringify(await controlRequest(frame, f.control))); return;
  }
  const kind = args[args.indexOf("get") + 1], name = args[args.indexOf("get") + 2];
  log({ kind: "get", resource: kind ?? "invalid" });
  const names = { namespace: t.namespace, deployment: t.deployment, replicaset: t.replicaSet, pod: t.pod };
  if (!kind || !(kind in names) || name !== names[kind as keyof typeof names]) throw new Error("synthetic route");
  const ids = { namespace: t.namespaceUid, deployment: t.deploymentUid, replicaset: t.replicaSetUid, pod: t.profile.uid };
  const metadata = { name, uid: ids[kind as keyof typeof ids], namespace: kind === "namespace" ? undefined : t.namespace,
    ownerReferences: kind === "replicaset" ? [{ controller: true, kind: "Deployment", name: t.deployment, uid: t.deploymentUid }]
      : kind === "pod" ? [{ controller: true, kind: "ReplicaSet", name: t.replicaSet, uid: t.replicaSetUid }] : undefined };
  const value = { kind: ({ namespace: "Namespace", deployment: "Deployment", replicaset: "ReplicaSet", pod: "Pod" })[kind as keyof typeof ids], metadata,
    ...(kind === "pod" ? { spec: { initContainers: [{ name: "azure-sas-receiver", image: t.image }] },
      status: { initContainerStatuses: [{ name: "azure-sas-receiver", imageID: "registry.example/services@" + t.runtimeImageDigest, state: { running: {} } }] } } : {}) };
  console.log(JSON.stringify(value));
}
main().catch(() => { console.error("synthetic_issuer_or_transport_refused"); process.exit(1); });
