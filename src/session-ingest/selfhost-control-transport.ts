/** Bun-only self-host ingest transport. Nothing here changes the global fetch
 * dispatcher, Postgres, Locker, or any other service in the shared image. */
import { X509Certificate, createPrivateKey } from "node:crypto";
import { readFileSync, statSync } from "node:fs";
import { introspectEndpoint } from "@rhc/auth/relaycontrol.ts";

const MAX_PEM = 128 * 1024;

function readPem(path: string): string {
  const file = statSync(path);
  if (!file.isFile() || file.size > MAX_PEM) throw new Error();
  const pem = readFileSync(path, "utf8");
  if (!pem || Buffer.byteLength(pem) > MAX_PEM) throw new Error();
  return pem;
}

function certificates(pem: string): X509Certificate[] {
  const pattern = /-----BEGIN CERTIFICATE-----\r?\n[A-Za-z0-9+/=\r\n]+\r?\n-----END CERTIFICATE-----/g;
  const blocks = pem.match(pattern);
  if (!blocks?.length || pem.replace(pattern, "").trim()) throw new Error();
  return blocks.map(block => new X509Certificate(block));
}

function loadIdentity(certFile: string, keyFile: string, caFile: string) {
  try {
    const cert = readPem(certFile), key = readPem(keyFile), ca = readPem(caFile);
    const [leaf, ...chain] = certificates(cert);
    if (!leaf || leaf.ca || chain.some(c => !c.ca) || certificates(ca).some(c => !c.ca)) throw new Error();
    if (!/^-----BEGIN ((?:RSA |EC )?PRIVATE KEY)-----\r?\n[A-Za-z0-9+/=\r\n]+\r?\n-----END \1-----$/.test(key.trim()) ||
        !leaf.checkPrivateKey(createPrivateKey(key)) || Date.parse(leaf.validFrom) > Date.now() || Date.parse(leaf.validTo) <= Date.now()) throw new Error();
    return { cert, key, ca, rejectUnauthorized: true };
  } catch {
    // Never expose key material, paths or crypto parser errors.
    throw new Error("Control mTLS requires a valid client certificate, matching private key and public CA bundle");
  }
}

export function ingestControlFetch(base: string, env: NodeJS.ProcessEnv, fallback: typeof fetch = fetch): typeof fetch {
  const certFile = env.RELAYCONTROL_CLIENT_CERT_FILE, keyFile = env.RELAYCONTROL_CLIENT_KEY_FILE;
  if (certFile === undefined && keyFile === undefined) return fallback;
  if (!certFile || !keyFile || !env.NODE_EXTRA_CA_CERTS)
    throw new Error("Control mTLS requires RELAYCONTROL_CLIENT_CERT_FILE, RELAYCONTROL_CLIENT_KEY_FILE and NODE_EXTRA_CA_CERTS");
  if (!process.versions.bun || env.NODE_TLS_REJECT_UNAUTHORIZED === "0" || process.env.NODE_TLS_REJECT_UNAUTHORIZED === "0")
    throw new Error("Control mTLS requires Bun with TLS verification enabled");
  const origin = new URL(base).origin;
  if (!origin.startsWith("https://") || (base !== origin && base !== origin + "/"))
    throw new Error("Control mTLS requires an HTTPS origin in RELAYCONTROL_INTROSPECT_URL");
  const endpoint = introspectEndpoint(origin);
  const history = new URL("shepherd-history-introspect", endpoint).href;
  const tls = loadIdentity(certFile, keyFile, env.NODE_EXTRA_CA_CERTS);
  // Bun's TLS options are per request. Disable reuse and redirects to keep
  // this identity on these two POSTs only, even across same-origin redirects.
  return (async (url: string | URL | Request, init?: RequestInit) => {
    if ((url !== endpoint && url !== history) || init?.method !== "POST" || new Headers(init.headers).has("host"))
      throw new Error("Unexpected Control mTLS destination");
    const options = { method: "POST", body: init.body, headers: init.headers, signal: init.signal,
      redirect: "error" as const, keepalive: false, tls };
    return fetch(url, options);
  }) as typeof fetch;
}
