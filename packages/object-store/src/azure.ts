/**
 * Azure Blob Storage. Shared Key, SAS or Entra ID bearer auth. Metadata names
 * must be C# identifiers, so `trace-id` is stored as `trace_id` and mapped
 * back on read (the Rust adapter does the same).
 */
import {
  BaseStore,
  cachedProvider,
  errorBody,
  metadataFromHeaders,
  objectSizeFromHeaders,
  send,
  type Expiring,
  type PutMode,
  type Provider,
  type Transport,
  responseText,
} from "./core.js";
import {
  encodeKeyPath,
  fromBase64,
  hmacSha256,
  rfc3986,
  toBase64,
} from "./crypto.js";
import { ObjectStoreError, errorForStatus } from "./errors.js";
import type { ObjectKey } from "./key.js";
import type {
  ByteRange,
  GetObject,
  Metadata,
  ObjectMeta,
  ObjectVersion,
} from "./types.js";
import { xmlElements, xmlText } from "./xml.js";
import { getUserDelegationKey, signUserDelegationSas, type UserDelegationKey } from "./azure-delegation.js";

export const AZURE_API_VERSION = "2021-12-02";
/** Longest presign with an Entra identity (user delegation SAS): 7 days minus the 10-minute key margin and a 5-minute skew. */
export const PRESIGN_MAX_SECONDS = 7 * 24 * 3600 - 15 * 60;

export type AzureAuth =
  /** Storage account key (customer config, Azurite). Enables presign. */
  | { kind: "sharedKey"; accountKey: string }
  /** A SAS (query string without `?`), e.g. a vended user-delegation SAS. */
  | { kind: "sas"; token: Provider<{ sas: string } & Expiring> }
  /** Entra ID access token. */
  | { kind: "bearer"; token: Provider<{ accessToken: string } & Expiring> };

export interface AzureBlobConfig {
  account: string;
  container: string;
  /**
   * Blob endpoint. Default `https://{account}.blob.core.windows.net`; Azurite
   * is `http://127.0.0.1:10000/devstoreaccount1`.
   */
  endpoint?: string;
  auth: AzureAuth;
  pageSize?: number;
  fetch?: typeof fetch;
  /**
   * Report a versioning account's `x-ms-version-id` as `version` on put, head and get (off by default, so every
   * existing store keeps its exact version objects and comparisons). The session-analysis runner turns it on: its
   * sweeper keeps exactly the version a result put created.
   */
  versionIds?: boolean;
}

const BACKEND = "azure";

class AzureTransport implements Transport {
  readonly backend = BACKEND;
  readonly #config: AzureBlobConfig;
  readonly #base: string;
  readonly #fetch: typeof fetch;
  readonly #sas?: () => Promise<{ sas: string }>;
  readonly #bearer?: () => Promise<{ accessToken: string }>;
  #delegation?: { key: UserDelegationKey; expiresAt: number };

  constructor(config: AzureBlobConfig) {
    this.#config = config;
    this.#base = (
      config.endpoint ?? `https://${config.account}.blob.core.windows.net`
    ).replace(/\/+$/, "");
    this.#fetch = config.fetch ?? ((...a) => fetch(...a));
    if (config.auth.kind === "sas")
      this.#sas = cachedProvider(config.auth.token);
    if (config.auth.kind === "bearer")
      this.#bearer = cachedProvider(config.auth.token);
  }

  #version(headers: Headers): ObjectVersion {
    return this.#config.versionIds ? versionOf(headers) : eTagOf(headers.get("etag"));
  }

  #blobUrl(key: string): URL {
    return new URL(
      `${this.#base}/${rfc3986(this.#config.container)}/${encodeKeyPath(key)}`,
    );
  }

  async #request(
    key: string,
    method: string,
    url: URL,
    headers: Headers,
    body?: Uint8Array,
    signal?: AbortSignal,
  ) {
    headers.set("x-ms-version", AZURE_API_VERSION);
    headers.set("x-ms-date", new Date().toUTCString());
    await azureAuthorizeRequest(this.#config.account, this.#config.auth, method, url, headers, body?.length ?? 0, {
      ...(this.#sas ? { sas: this.#sas } : {}),
      ...(this.#bearer ? { bearer: this.#bearer } : {}),
    });
    return send(
      BACKEND,
      key,
      url,
      {
        method,
        headers,
        ...(body ? { body: body as Uint8Array<ArrayBuffer> } : {}),
        ...(signal ? { signal } : {}),
      },
      this.#fetch,
    );
  }

  async put(
    key: ObjectKey,
    body: Uint8Array,
    mode: PutMode,
    metadata: Metadata,
    contentType: string,
    signal?: AbortSignal,
  ): Promise<ObjectVersion> {
    const headers = new Headers({
      "content-type": contentType,
      "x-ms-blob-type": "BlockBlob",
    });
    for (const [k, v] of Object.entries(metadata)) {
      headers.set(`x-ms-meta-${k.replaceAll("-", "_")}`, v);
    }
    if (mode.kind === "create") headers.set("if-none-match", "*");
    if (mode.kind === "update") {
      if (!mode.version.eTag) {
        throw new ObjectStoreError(
          "invalid_argument",
          BACKEND,
          `${key}: ifMatch needs an eTag`,
        );
      }
      headers.set("if-match", mode.version.eTag);
    }
    const res = await this.#request(
      key,
      "PUT",
      this.#blobUrl(key),
      headers,
      body,
      signal,
    );
    // A versioning account names the version this put created (x-ms-version-id), as S3 does.
    if (res.ok) return this.#version(res.headers);
    const text = await errorBody(res);
    if (mode.kind === "create" && (res.status === 409 || res.status === 412)) {
      throw new ObjectStoreError("already_exists", BACKEND, `${key} exists`, {
        status: res.status,
      });
    }
    throw errorForStatus(BACKEND, key, res.status, text);
  }

  async delete(key: ObjectKey): Promise<void> {
    const res = await this.#request(
      key,
      "DELETE",
      this.#blobUrl(key),
      new Headers(),
    );
    // The body carries Azure's <Code> (AuthorizationPermissionMismatch, KeyBasedAuthenticationNotPermitted, ...).
    if (!res.ok && res.status !== 404)
      throw errorForStatus(BACKEND, key, res.status, await errorBody(res));
  }

  async head(key: ObjectKey, options?: { signal?: AbortSignal }): Promise<ObjectMeta | undefined> {
    const res = await this.#request(
      key,
      "HEAD",
      this.#blobUrl(key),
      new Headers(),
      undefined,
      options?.signal,
    );
    if (res.status === 404) return undefined;
    if (!res.ok) throw errorForStatus(BACKEND, key, res.status, "");
    return {
      key,
      size: Number(res.headers.get("content-length") ?? 0),
      lastModified: new Date(res.headers.get("last-modified") ?? 0),
      version: this.#version(res.headers),
      metadata: metadataFromHeaders(res.headers, "x-ms-meta-", "_"),
    };
  }

  async getObject(key: ObjectKey, range?: ByteRange, options?: { signal?: AbortSignal }): Promise<GetObject> {
    const headers = new Headers();
    if (range)
      headers.set("x-ms-range", `bytes=${range.start}-${range.end - 1}`);
    const res = await this.#request(key, "GET", this.#blobUrl(key), headers, undefined, options?.signal);
    if (!res.ok || !res.body)
      throw errorForStatus(BACKEND, key, res.status, await errorBody(res));
    return {
      meta: {
        key,
        size: objectSizeFromHeaders(res.headers),
        lastModified: new Date(res.headers.get("last-modified") ?? 0),
        version: this.#version(res.headers),
        metadata: metadataFromHeaders(res.headers, "x-ms-meta-", "_"),
      },
      body: res.body,
    };
  }

  async list(
    prefix: string,
    cursor: string | undefined,
    pageSize: number,
    options?: { signal?: AbortSignal },
  ) {
    return (await this.#listPage(prefix, cursor, pageSize, options)).page;
  }

  async listFolder(
    prefix: string,
    cursor: string | undefined,
    pageSize: number,
  ) {
    const { page, text } = await this.#listPage(
      prefix,
      cursor,
      pageSize,
      undefined,
      "/",
    );
    const folders = xmlElements(text, "BlobPrefix").map(
      (b) => xmlText(b, "Name") ?? "",
    );
    return { ...page, folders };
  }

  async #listPage(
    prefix: string,
    cursor: string | undefined,
    pageSize: number,
    options?: { signal?: AbortSignal },
    delimiter?: string,
  ): Promise<{
    page: { items: ObjectMeta[]; nextCursor?: string };
    text: string;
  }> {
    const url = new URL(`${this.#base}/${rfc3986(this.#config.container)}`);
    url.searchParams.set("restype", "container");
    url.searchParams.set("comp", "list");
    url.searchParams.set("prefix", prefix);
    url.searchParams.set("maxresults", String(pageSize));
    if (delimiter) url.searchParams.set("delimiter", delimiter);
    if (cursor) url.searchParams.set("marker", cursor);
    const res = await this.#request(prefix, "GET", url, new Headers(), undefined, options?.signal);
    // The status first: a 403/404 whose error body resets must still be that status, not a retryable reset.
    if (!res.ok) throw errorForStatus(BACKEND, prefix, res.status, await errorBody(res));
    const text = await responseText(BACKEND, prefix, res);
    const items: ObjectMeta[] = xmlElements(text, "Blob").map((b) => ({
      key: (xmlText(b, "Name") ?? "") as ObjectKey,
      size: Number(xmlText(b, "Content-Length") ?? 0),
      lastModified: new Date(xmlText(b, "Last-Modified") ?? 0),
      version: eTagOf(xmlText(b, "Etag") ?? null),
      metadata: {},
    }));
    const next = xmlText(text, "NextMarker");
    // `xmlText` already decoded entities; decoding again would alter a
    // cursor that legitimately contains "&amp;".
    return { page: next ? { items, nextCursor: next } : { items }, text };
  }

  /**
   * A read-only, blob-scoped presigned GET. With an Entra bearer token: a USER DELEGATION SAS (works with Shared Key
   * disabled; the identity needs generateUserDelegationKey, in Storage Blob Data Contributor). With an account key:
   * a service SAS (the key is that deployment's only credential). A vended SAS cannot mint another SAS.
   */
  async presignGet(key: ObjectKey, ttlSeconds: number): Promise<URL> {
    const auth = this.#config.auth;
    if (this.#bearer) {
      // Bearer only: a user delegation key lives at most 7 days and must outlive the SAS (we add 10 minutes), so refuse
      // early and plainly. A Shared Key service SAS keeps the base store's full 7-day range.
      if (!Number.isFinite(ttlSeconds) || ttlSeconds <= 0 || ttlSeconds > PRESIGN_MAX_SECONDS)
        throw new ObjectStoreError("unsupported", BACKEND, `presignGet ttlSeconds must be between 1 and ${PRESIGN_MAX_SECONDS} with an Entra identity (a user delegation key lives at most 7 days)`);
      const now = Date.now();
      const expiry = new Date(now + ttlSeconds * 1000);
      // One delegation key covers many presigns: reuse it while it outlives this SAS by at least 5 minutes.
      if (!this.#delegation || this.#delegation.expiresAt - 5 * 60_000 < expiry.getTime()) {
        const keyExpiry = new Date(Math.max(now + 60 * 60_000, expiry.getTime() + 10 * 60_000));
        const delegation = await getUserDelegationKey({
          endpoint: this.#base,
          accessToken: (await this.#bearer()).accessToken,
          start: new Date(now - 60_000),
          expiry: keyExpiry,
          version: AZURE_API_VERSION,
          fetch: this.#fetch,
        });
        this.#delegation = { key: delegation, expiresAt: Date.parse(delegation.signedExpiry) };
      }
      const sas = await signUserDelegationSas({
        account: this.#config.account,
        container: this.#config.container,
        blob: key,
        permissions: "r",
        start: new Date(now - 60_000),
        expiry,
        key: this.#delegation.key,
        version: AZURE_API_VERSION,
      });
      const url = this.#blobUrl(key);
      new URLSearchParams(sas).forEach((v, k) => url.searchParams.set(k, v));
      return url;
    }
    if (auth.kind !== "sharedKey") {
      throw new ObjectStoreError(
        "unsupported",
        BACKEND,
        "presignGet needs an Entra identity or an account key (a vended SAS cannot mint another SAS)",
      );
    }
    const expiry = new Date(Date.now() + ttlSeconds * 1000)
      .toISOString()
      .replace(/\.\d{3}Z$/, "Z");
    const canonicalResource = `/blob/${this.#config.account}/${this.#config.container}/${key}`;
    const fields = {
      sp: "r",
      st: "",
      se: expiry,
      cr: canonicalResource,
      si: "",
      sip: "",
      spr: "",
      sv: AZURE_API_VERSION,
      sr: "b",
      snapshot: "",
      ses: "",
      rscc: "",
      rscd: "",
      rsce: "",
      rscl: "",
      rsct: "",
    };
    const sig = toBase64(
      await hmacSha256(
        fromBase64(auth.accountKey),
        Object.values(fields).join("\n"),
      ),
    );
    const url = this.#blobUrl(key);
    url.searchParams.set("sv", fields.sv);
    url.searchParams.set("sr", fields.sr);
    url.searchParams.set("sp", fields.sp);
    url.searchParams.set("se", fields.se);
    url.searchParams.set("sig", sig);
    return url;
  }
}

function eTagOf(eTag: string | null): ObjectVersion {
  return eTag ? { eTag } : {};
}

/** ETag plus, on a versioning account, the exact version id (x-ms-version-id). */
function versionOf(headers: Headers): ObjectVersion {
  const version = headers.get("x-ms-version-id");
  return { ...eTagOf(headers.get("etag")), ...(version ? { version } : {}) };
}

/**
 * The Shared Key `Authorization` header value for one request (Blob service, the
 * 2009-09-19+ string-to-sign). Exported so the strict Azure eraser signs with the
 * same bytes as the store; `headers` must already carry x-ms-date and x-ms-version.
 */
export async function azureSharedKeyAuthorization(
  account: string,
  accountKey: string,
  method: string,
  url: URL,
  headers: Headers,
  contentLength: number,
): Promise<string> {
  const h = (name: string) => headers.get(name) ?? "";
  const msHeaders: [string, string][] = [];
  headers.forEach((value, name) => {
    const lower = name.toLowerCase();
    if (lower.startsWith("x-ms-")) msHeaders.push([lower, value.trim()]);
  });
  msHeaders.sort(([a], [b]) => (a < b ? -1 : 1));
  const params = [...url.searchParams.entries()]
    .map(([k, v]) => [k.toLowerCase(), v] as const)
    .sort(([a], [b]) => (a < b ? -1 : 1));
  const resource =
    `/${account}${url.pathname}` +
    params.map(([k, v]) => `\n${k}:${v}`).join("");
  const stringToSign = [
    method,
    h("content-encoding"),
    h("content-language"),
    contentLength > 0 ? String(contentLength) : "",
    h("content-md5"),
    h("content-type"),
    "",
    h("if-modified-since"),
    h("if-match"),
    h("if-none-match"),
    h("if-unmodified-since"),
    h("range"),
    msHeaders.map(([k, v]) => `${k}:${v}`).join("\n"),
    resource,
  ].join("\n");
  return `SharedKey ${account}:${toBase64(await hmacSha256(fromBase64(accountKey), stringToSign))}`;
}

/**
 * Authorize one Blob request with any credential: Shared Key (signed header), a SAS (query parameters) or an Entra
 * bearer token (Authorization: Bearer). `headers` must already carry x-ms-date and x-ms-version. Shared with the
 * strict eraser and the versioning probe so every caller supports every credential the same way. `cached` lets the
 * store pass its cached providers; otherwise the auth's own provider is called.
 */
export async function azureAuthorizeRequest(
  account: string,
  auth: AzureAuth,
  method: string,
  url: URL,
  headers: Headers,
  contentLength: number,
  cached: { sas?: () => Promise<{ sas: string }>; bearer?: () => Promise<{ accessToken: string }> } = {},
): Promise<void> {
  if (auth.kind === "sharedKey") {
    headers.set("authorization", await azureSharedKeyAuthorization(account, auth.accountKey, method, url, headers, contentLength));
  } else if (auth.kind === "sas") {
    const token = cached.sas ? await cached.sas() : typeof auth.token === "function" ? await auth.token() : auth.token;
    new URLSearchParams(token.sas.replace(/^\?/, "")).forEach((v, k) => url.searchParams.set(k, v));
  } else {
    const token = cached.bearer ? await cached.bearer() : typeof auth.token === "function" ? await auth.token() : auth.token;
    headers.set("authorization", `Bearer ${token.accessToken}`);
  }
}

export function createAzureBlobStore(config: AzureBlobConfig): BaseStore {
  return new BaseStore(new AzureTransport(config), config.pageSize);
}
