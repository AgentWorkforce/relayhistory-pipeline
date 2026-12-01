import { ReceiverState, type Profile } from "../protocol.ts";
export const config: Profile = { uid: "11111111-1111-4111-8111-111111111111", subscriptionId: "22222222-2222-4222-8222-222222222222", account: "syntheticaccount", container: "sessions", permissions: "rl", maxMinutes: 15 };
export const at = Date.parse("2026-01-01T00:00:00Z");
export function credential(now: number, change: Record<string, unknown> = {}) {
  const expiration = new Date(now + 899000).toISOString();
  const sasToken = new URLSearchParams({ sp: config.permissions, st: new Date(now - 60000).toISOString(), se: expiration,
    spr: "https", sv: "2023-11-03", sr: "c", skoid: config.uid, sktid: config.subscriptionId,
    skt: new Date(now - 60000).toISOString(), ske: new Date(now + 3600000).toISOString(), sks: "b", skv: "2023-11-03", sig: Buffer.alloc(32, 5).toString("base64") }).toString();
  return { provider: "azure", ...Object.fromEntries(Object.entries(config).filter(([k]) => ["subscriptionId", "account", "container", "permissions"].includes(k))), expiration, sasToken, ...change };
}
export function prepared(state: ReceiverState, now: number, id: string) {
  const p = state.command({ op: "prepare", uid: config.uid, deadline: now + 60000 }) as { uid: string; publicKey: string; deadline: number };
  state.command({ op: "bind", uid: config.uid, publicKey: p.publicKey, requestId: id });
  return { op: "deliver", uid: config.uid, publicKey: p.publicKey, requestId: id };
}
