/**
 * Seals the manifest keys ingest sends over Postgres NOTIFY (manifest-advance.ts), so a database role that
 * listens learns no org, machine or session id: only that something was stored.
 *
 * AES-256-GCM under one random key kept in the install's own bucket, created by whichever service needs it first.
 * Reading that object takes the same bucket access that reads the sessions themselves, so it widens nothing, and
 * a service without it only loses the hint: the scheduled scan still finds the session. Deleting the object
 * and restarting ingest rotates the key; the indexer reads it again when a seal does not open, at most once a minute.
 */
import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import { isObjectStoreError, objectKey, readAll, type ObjectStore } from "./vendor.ts";

/** Under `<root>/.live/v1/`, which the documented `<root>/<any>/v1/<any>` object policies already cover. */
export const hintKeyObject = (keyRoot: string) => `${keyRoot}/.live/v1/hint-key.json`;
const CONTEXT = Buffer.from("96bulls manifest advance v1");
const STORE_MS = 5_000;
const REREAD_MS = 60_000;

export class HintSeal {
  private key: Promise<Buffer> | undefined;
  private readAt = -Infinity;

  constructor(private readonly store: ObjectStore, private readonly keyRoot: string, private readonly now: () => number = Date.now) {}

  async seal(text: string): Promise<string> {
    const iv = randomBytes(12), cipher = createCipheriv("aes-256-gcm", await this.load(true), iv).setAAD(CONTEXT);
    return Buffer.concat([iv, cipher.update(text, "utf8"), cipher.final(), cipher.getAuthTag()]).toString("base64url");
  }

  /** Null for anything this install did not seal. */
  async open(sealed: string): Promise<string | null> {
    const bytes = Buffer.from(sealed, "base64url");
    if (bytes.length < 28) return null;
    const first = this.key;
    const opened = first ? decrypt(await first.catch(() => null), bytes) : null;
    if (opened !== null) return opened;
    // No key yet, or ingest seals with a newer one.
    if (this.key === first) {
      if (this.now() - this.readAt < REREAD_MS) return null;
      this.key = undefined;
    }
    return decrypt(await this.load(false), bytes);
  }

  private load(create: boolean): Promise<Buffer> {
    if (this.key) return this.key;
    this.readAt = this.now();
    const loading = this.fetch(create);
    this.key = loading;
    loading.catch(() => { if (this.key === loading) this.key = undefined; });
    return loading;
  }

  private async fetch(create: boolean): Promise<Buffer> {
    const at = objectKey(hintKeyObject(this.keyRoot));
    const read = async () => {
      const object = await this.store.getObject(at, undefined, { signal: AbortSignal.timeout(STORE_MS) });
      const key = Buffer.from(String((JSON.parse(new TextDecoder().decode(await readAll(object.body))) as { key?: unknown }).key), "base64");
      if (key.length !== 32) throw new Error("the hint key object is not valid");
      return key;
    };
    try { return await read(); }
    catch (error) { if (!create || !isObjectStoreError(error, "not_found")) throw error; }
    try {
      await this.store.put(at, new TextEncoder().encode(JSON.stringify({ v: 1, key: randomBytes(32).toString("base64") })), { ifNoneMatch: true, contentType: "application/json" });
    } catch (error) {
      if (!isObjectStoreError(error, "already_exists") && !isObjectStoreError(error, "precondition_failed")) throw error;
    }
    return read(); // what is stored, whoever wrote it
  }
}

function decrypt(key: Buffer | null, bytes: Buffer): string | null {
  if (!key) return null;
  try {
    const decipher = createDecipheriv("aes-256-gcm", key, bytes.subarray(0, 12)).setAAD(CONTEXT);
    decipher.setAuthTag(bytes.subarray(-16));
    return Buffer.concat([decipher.update(bytes.subarray(12, -16)), decipher.final()]).toString("utf8");
  } catch { return null; }
}
