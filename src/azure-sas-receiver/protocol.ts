/** Public delivery protocol. No provider login, keys or broker transport. */
import { newKeyPair, open, type Envelope } from "./envelope.ts";

export const CONTROL_DIR = "/run/azure-sas/control";
export const LEASE_DIR = "/lease/socket";
export const MAX_BODY = 32768;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export const permissions = ["r", "rl", "racw", "racwl"] as const;
export type Profile = { uid: string; subscriptionId: string; account: string; container: string; permissions: typeof permissions[number]; maxMinutes: number };
export const refused = (): never => { throw new Error("azure_sas_refused"); };
export function need(value: unknown): asserts value { if (!value) refused(); }
export function record(value: unknown): Record<string, unknown> {
  need(value && typeof value === "object" && !Array.isArray(value));
  return value as Record<string, unknown>;
}
export function exact(value: unknown, names: string[]): Record<string, unknown> {
  const r = record(value);
  need(Object.keys(r).sort().join() === names.slice().sort().join());
  return r;
}
/** JSON.parse validates syntax; this bounded second walk rejects duplicate keys,
 * including escaped equivalents. It never emits input in an error. */
export function strictJson(raw: Buffer): unknown {
  need(raw.length > 0 && raw.length <= MAX_BODY);
  const s = new TextDecoder("utf-8", { fatal: true }).decode(raw);
  const parsed: unknown = JSON.parse(s);
  let i = 0;
  const ws = () => { while (/\s/.test(s[i] ?? "") && i < s.length) i++; };
  const string = () => {
    const start = i++;
    while (i < s.length) { if (s[i++] === "\\") i++; else if (s[i - 1] === '"') return JSON.parse(s.slice(start, i)) as string; }
    return refused();
  };
  function walk(depth: number): void {
    need(depth <= 8); ws();
    if (s[i] === "{") {
      i++; ws(); const keys = new Set<string>();
      if (s[i] === "}") { i++; return; }
      for (;;) {
        ws(); need(s[i] === '"'); const k = string(); need(!keys.has(k)); keys.add(k);
        ws(); need(s[i++] === ":"); walk(depth + 1); ws();
        if (s[i++] === "}") return; need(s[i - 1] === ",");
      }
    }
    if (s[i] === "[") {
      i++; ws(); if (s[i] === "]") { i++; return; }
      for (;;) { walk(depth + 1); ws(); if (s[i++] === "]") return; need(s[i - 1] === ","); }
    }
    if (s[i] === '"') { string(); return; }
    while (i < s.length && !/[\s,}\]]/.test(s[i]!)) i++;
  }
  walk(0); ws(); need(i === s.length); return parsed;
}
export function profile(value: unknown): Profile {
  const p = exact(value, ["uid", "subscriptionId", "account", "container", "permissions", "maxMinutes"]);
  need(typeof p.uid === "string" && UUID.test(p.uid));
  need(typeof p.subscriptionId === "string" && UUID.test(p.subscriptionId));
  need(typeof p.account === "string" && /^[a-z0-9]{3,24}$/.test(p.account));
  need(typeof p.container === "string" && /^(?=.{3,63}$)[a-z0-9]+(?:-[a-z0-9]+)*$/.test(p.container));
  need(permissions.includes(p.permissions as Profile["permissions"]));
  need(Number.isInteger(p.maxMinutes) && Number(p.maxMinutes) >= 15 && Number(p.maxMinutes) <= 60);
  return p as Profile;
}
export function profileFromEnv(env: NodeJS.ProcessEnv): Profile {
  const keys = ["AZURE_SAS_POD_UID", "AZURE_SAS_SUBSCRIPTION_ID", "AZURE_SAS_ACCOUNT", "AZURE_SAS_CONTAINER", "AZURE_SAS_PERMISSIONS", "AZURE_SAS_MAX_MINUTES"];
  need(Object.keys(env).filter(k => k.startsWith("AZURE_SAS_")).every(k => keys.includes(k)));
  for (const key of ["AZURE_CLIENT_SECRET", "AZURE_CLIENT_ID", "AZURE_TENANT_ID", "AZURE_FEDERATED_TOKEN_FILE", "AZURE_STORAGE_KEY", "AZURE_STORAGE_SAS_TOKEN", "AZURE_ACCESS_TOKEN", "AZURE_CONFIG_DIR", "LOCKER_AZURE_ACCOUNT_KEY", "INGEST_PUBLISH_AZURE_ACCOUNT_KEY_FILE"])
    need(!env[key]);
  need(env.AZURE_SAS_MAX_MINUTES === undefined || /^\d{2}$/.test(env.AZURE_SAS_MAX_MINUTES));
  return profile({ uid: env.AZURE_SAS_POD_UID, subscriptionId: env.AZURE_SAS_SUBSCRIPTION_ID,
    account: env.AZURE_SAS_ACCOUNT, container: env.AZURE_SAS_CONTAINER,
    permissions: env.AZURE_SAS_PERMISSIONS, maxMinutes: Number(env.AZURE_SAS_MAX_MINUTES ?? "15") });
}
export function timestamp(value: unknown): number {
  need(typeof value === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,7})?Z$/.test(value));
  const t = Date.parse(value); need(Number.isFinite(t) && new Date(t).toISOString().slice(0, 19) === value.slice(0, 19)); return t;
}
/** The unchanged application's lease protocol accepts millisecond precision.
 * Provider delegation-key metadata may separately carry seven fractional digits. */
export function applicationLeaseTimestamp(value: unknown): number {
  need(typeof value === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z$/.test(value));
  const time = timestamp(value);
  const canonical = value.replace(/(?:\.(\d{1,3}))?Z$/, (_s, f: string | undefined) => `.${(f ?? "").padEnd(3, "0")}Z`);
  need(new Date(time).toISOString() === canonical); return time;
}
export function envelope(value: unknown): Envelope {
  const e = exact(value, ["v", "alg", "epk", "iv", "ct", "tag"]);
  need(e.v === 1 && e.alg === "X25519-HKDF-SHA256-A256GCM");
  for (const [key, size] of [["epk", 32], ["iv", 12], ["tag", 16], ["ct", undefined]] as const) {
    const v = e[key]; need(typeof v === "string" && v.length > 0 && v.length <= 16384);
    const b = Buffer.from(v, "base64"); need(b.toString("base64") === v && (size === undefined || b.length === size));
  }
  return e as unknown as Envelope;
}
type Lease = { sas: string; expiresAt: string };
type Challenge = ReturnType<typeof newKeyPair> & { deadline: number; monotonicDeadline: number; requestId?: string };
/** Synchronous state transitions cannot interleave with another request after body parsing. */
export class ReceiverState {
  readonly #config: Readonly<Profile>;
  get config(): Readonly<Profile> { return this.#config; }
  private challenge?: Challenge;
  private lease?: Lease;
  private acceptedRequest?: string;
  private leaseMonotonicEnd = 0;
  constructor(config: Profile, private wall = Date.now, private mono = () => performance.now()) {
    this.#config = Object.freeze(profile(structuredClone(config)));
  }
  private current(): Challenge | undefined {
    if (this.challenge && (this.wall() >= this.challenge.deadline || this.mono() >= this.challenge.monotonicDeadline)) this.challenge = undefined;
    return this.challenge;
  }
  status() {
    return { schema: "azure-sas-receiver-status/v1", ...this.#config,
      pending: !!this.current(), requestId: this.acceptedRequest ?? null,
      expiresAt: this.lease?.expiresAt ?? null,
      ready: !!this.lease && applicationLeaseTimestamp(this.lease.expiresAt) > this.wall() + 30000 && this.leaseMonotonicEnd > this.mono() + 30000 };
  }
  read(): Lease {
    need(this.lease && applicationLeaseTimestamp(this.lease.expiresAt) > this.wall() && this.mono() < this.leaseMonotonicEnd); return { ...this.lease };
  }
  command(input: unknown): unknown {
    const f = record(input); need(f.uid === this.#config.uid);
    if (f.op === "status") { exact(f, ["op", "uid"]); return this.status(); }
    if (f.op === "prepare") {
      exact(f, ["op", "uid", "deadline"]); need(!this.current());
      const wall = this.wall(), mono = this.mono();
      need(Number.isSafeInteger(f.deadline) && Number(f.deadline) > wall && Number(f.deadline) <= wall + 60000);
      this.challenge = { ...newKeyPair(), deadline: Number(f.deadline), monotonicDeadline: mono + Number(f.deadline) - wall };
      return { uid: this.#config.uid, publicKey: this.challenge.publicKey, deadline: this.challenge.deadline };
    }
    const c = this.current(); need(c && f.publicKey === c.publicKey);
    need(typeof f.requestId === "string" && /^[A-Za-z0-9_-]{1,128}$/.test(f.requestId));
    if (f.op === "bind") {
      exact(f, ["op", "uid", "publicKey", "requestId"]); need(!c.requestId && f.requestId !== this.acceptedRequest);
      c.requestId = f.requestId; return { bound: true };
    }
    exact(f, ["op", "uid", "publicKey", "requestId", "envelope"]);
    need(f.op === "deliver" && c.requestId === f.requestId);
    // A matching delivery attempt consumes its private key even if decrypt/scope checks fail.
    this.challenge = undefined;
    const v = exact(strictJson(Buffer.from(open(envelope(f.envelope), c.privateKey, f.requestId))),
      ["provider", "subscriptionId", "account", "container", "permissions", "expiration", "sasToken"]);
    need(v.provider === "azure" && v.subscriptionId === this.#config.subscriptionId && v.account === this.#config.account
      && v.container === this.#config.container && v.permissions === this.#config.permissions);
    const expiry = applicationLeaseTimestamp(v.expiration), now = this.wall(), acceptedAtMono = this.mono();
    need(expiry > now + 30000 && expiry <= now + this.#config.maxMinutes * 60000);
    need(typeof v.sasToken === "string" && v.sasToken.length <= 8192 && !/[\s\x00-\x1f?]/.test(v.sasToken));
    const fields = "sp st se spr sv sr skoid sktid skt ske sks skv sig".split(" ");
    for (const part of v.sasToken.split("&")) decodeURIComponent(part);
    const sas = new URLSearchParams(v.sasToken);
    need(sas.size === fields.length && fields.every(k => sas.getAll(k).length === 1 && sas.get(k)));
    need(sas.get("sv") === "2023-11-03" && sas.get("sp") === this.#config.permissions && sas.get("sr") === "c" && sas.get("spr") === "https");
    need(UUID.test(sas.get("skoid")!) && UUID.test(sas.get("sktid")!));
    const signature = Buffer.from(sas.get("sig")!, "base64");
    need(signature.length === 32 && signature.toString("base64") === sas.get("sig"));
    need(applicationLeaseTimestamp(sas.get("se")) === expiry && timestamp(sas.get("st")) <= now && sas.get("sks") === "b"
      && timestamp(sas.get("skt")) <= now && timestamp(sas.get("ske")) >= expiry);
    need(!this.lease || expiry > applicationLeaseTimestamp(this.lease.expiresAt));
    const leaseEnd = acceptedAtMono + expiry - now;
    need(this.wall() < c.deadline && this.mono() < c.monotonicDeadline && this.mono() < leaseEnd);
    this.lease = { sas: v.sasToken, expiresAt: String(v.expiration) };
    this.leaseMonotonicEnd = leaseEnd; this.acceptedRequest = f.requestId;
    return { accepted: true };
  }
}
