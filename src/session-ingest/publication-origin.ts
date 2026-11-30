/** Process-trusted physical publication destination, derived with the store config.
 * Never construct this from an event, image, GC ticket or legacy pointer row.
 * The digest contains no credentials; SQL persists it at generation birth.
 * This capability prevents accidental data-to-authority promotion inside the
 * process; it is not an attestation against a compromised configured writer.
 */
import { createHash } from "node:crypto";
import { assertDestinationUrl, type DestinationPolicy } from "../shared/destination-url.ts";
import { azureStorageNamespace } from "../shared/storage-namespace.ts";
import type { AzureBlobSettings } from "../shared/azure-blob-settings.ts";
import type { PublicationTarget } from "./publication-protocol.ts";

const capability = Symbol("publication-store-origin");
const issued = new WeakSet<object>();
const refused = (): never => { throw Object.assign(new Error("publication_origin_invalid"), { code: "publication_origin_invalid" }); };
const hex = /^[a-f0-9]{64}$/;
export interface PublicationStoreOrigin {
  readonly [capability]: true;
  readonly provider: "s3" | "gcs" | "azure";
  readonly bucket: string;
  readonly region: string;
  readonly keyRoot: string;
  readonly sha256: string;
}
function make(provider: PublicationStoreOrigin["provider"], bucket: string, region: string, keyRoot: string, sha256: string): PublicationStoreOrigin {
  if (!/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/.test(bucket) || bucket.includes("..")
    || !/^[a-z0-9-]{1,63}$/.test(region) || !/^[a-z0-9][a-z0-9-]{0,62}$/.test(keyRoot) || !hex.test(sha256)) refused();
  const origin = Object.freeze({ [capability]: true as const, provider, bucket, region, keyRoot, sha256 });
  issued.add(origin);
  return origin;
}

/** The same endpoint used by createS3Store. Explicit default AWS and implicit
 * default AWS configurations identify the same physical bucket. S3-compatible
 * endpoints and GCS interop endpoints remain separate physical destinations.
 */
export function s3PublicationOrigin(
  settings: Readonly<{ provider: "s3" | "gcs"; bucket: string; region: string; keyRoot: string; endpoint?: string }>,
  policy: Readonly<DestinationPolicy> = { allowInClusterHttp: false },
): PublicationStoreOrigin {
  if (!settings || ![Object.prototype, null].includes(Object.getPrototypeOf(settings))
    || Reflect.ownKeys(settings).some(k => typeof k !== "string" || !["provider", "bucket", "region", "keyRoot", "endpoint"].includes(k))
    || Object.values(Object.getOwnPropertyDescriptors(settings)).some(d => !("value" in d))
    || !["s3", "gcs"].includes(settings.provider) || typeof settings.bucket !== "string"
    || typeof settings.region !== "string" || typeof settings.keyRoot !== "string"
    || !policy || typeof policy.allowInClusterHttp !== "boolean") refused();
  if (settings.provider === "gcs" && settings.endpoint === undefined) refused();
  const raw = settings.endpoint ?? `https://s3.${settings.region}.amazonaws.com`;
  // Reject syntax the URL parser could discard before identifying the store.
  // eslint-disable-next-line no-control-regex
  if (typeof raw !== "string" || /[\u0000-\u0020\u007f?#@]/.test(raw)) refused();
  let endpoint: string;
  try { endpoint = assertDestinationUrl("INGEST_PUBLISH_S3_ENDPOINT", raw, policy, { allowPath: false }).origin; }
  catch { return refused(); }
  return make(settings.provider, settings.bucket, settings.region, settings.keyRoot,
    createHash("sha256").update(JSON.stringify(["relay.publication.origin", 1, settings.provider, endpoint, settings.bucket, settings.region, settings.keyRoot])).digest("hex"));
}

/** Reuse the qualified Azure namespace verbatim, including its account and
 * normalized endpoint, so prepare_azure receives the same independent binding.
 */
export function azurePublicationOrigin(settings: Readonly<AzureBlobSettings>, region: string, keyRoot: string,
  policy: Readonly<DestinationPolicy> = { allowInClusterHttp: false }): PublicationStoreOrigin {
  const namespace = azureStorageNamespace(settings, keyRoot, policy);
  return make("azure", namespace.container, region, keyRoot, namespace.storageNamespaceSha256);
}

/** Legacy publication callers may omit origin and remain unqualified. A plain
 * serialized digest is never promoted into a process-trusted capability.
 */
export function publicationStoreOrigin(target: PublicationTarget): PublicationStoreOrigin | undefined {
  const origin = target.origin;
  if (origin === undefined) return undefined;
  if (!origin || !issued.has(origin) || origin[capability] !== true || !Object.isFrozen(origin) || !hex.test(origin.sha256)
    || origin.provider !== target.provider || origin.bucket !== target.bucket || origin.region !== target.region || origin.keyRoot !== target.keyRoot
    || (target.provider === "azure" ? target.storageNamespaceSha256 !== origin.sha256 : target.storageNamespaceSha256 !== undefined)) refused();
  return origin;
}
