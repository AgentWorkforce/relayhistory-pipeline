/** Physical Azure namespace identity for PRIVATE, process-trusted writers.
 * Construct from the same validated settings used to build the native store,
 * then carry this capability with that store/reader. Never construct it from
 * notifications, manifest extensions, erase requests or legacy pointer rows.
 * This is not a database-enforced attestation against a compromised writer.
 */
import { createHash } from "node:crypto";
import { azureBlobSettings, type AzureBlobSettings } from "./azure-blob-settings.ts";
import type { DestinationPolicy } from "./destination-url.ts";

const capability = Symbol("azure-storage-namespace");
const refused = (): never => { throw Object.assign(new Error("storage_namespace_invalid"), { code: "storage_namespace_invalid" }); };
const fields = new Set(["account", "container", "endpoint"]);

export interface AzureStorageNamespace {
  readonly [capability]: true;
  readonly provider: "azure";
  readonly account: string;
  readonly endpoint: string;
  readonly container: string;
  readonly keyRoot: string;
  readonly storageNamespaceSha256: string;
}

/** No ambient environment, secret reads, I/O or stored keys. Default and
 * explicit public Azure endpoints have the same physical identity. Existing
 * eraseStoreRef remains a separate retry/configuration binding.
 */
export function azureStorageNamespace(
  destination: Readonly<AzureBlobSettings>,
  keyRoot: string,
  policy: Readonly<DestinationPolicy> = { allowInClusterHttp: false },
): AzureStorageNamespace {
  if (!destination || typeof destination !== "object" || Array.isArray(destination)
    || (Object.getPrototypeOf(destination) !== Object.prototype && Object.getPrototypeOf(destination) !== null)
    || !Object.hasOwn(destination, "account") || !Object.hasOwn(destination, "container")
    || Reflect.ownKeys(destination).some(k => typeof k !== "string" || !fields.has(k))
    || Object.values(Object.getOwnPropertyDescriptors(destination)).some(d => !("value" in d))
    || typeof destination.account !== "string" || typeof destination.container !== "string"
    || (destination.endpoint !== undefined && typeof destination.endpoint !== "string")
    || typeof keyRoot !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(keyRoot)
    || !policy || typeof policy.allowInClusterHttp !== "boolean") refused();
  const raw = destination.endpoint;
  // The URL parser must not discard whitespace, empty query/fragment markers,
  // userinfo, or controls before we compare the configured destination.
  // eslint-disable-next-line no-control-regex
  if (raw !== undefined && (raw !== raw.trim() || /[\u0000-\u001f\u007f\s?#@]/.test(raw))) refused();
  const settings = azureBlobSettings({
    SESSION_ANALYSIS_AZURE_ACCOUNT: destination.account,
    SESSION_ANALYSIS_AZURE_CONTAINER: destination.container,
    ...(raw !== undefined ? { SESSION_ANALYSIS_AZURE_ENDPOINT: raw } : {}),
    ALLOW_IN_CLUSTER_HTTP: policy.allowInClusterHttp ? "true" : "false",
  }, refused);
  const endpoint = settings.endpoint ?? `https://${settings.account}.blob.core.windows.net`;
  const canonical = JSON.stringify([
    "relay.storage.namespace", 1, "azure", settings.account, endpoint, settings.container, keyRoot,
  ]);
  return Object.freeze({
    [capability]: true as const,
    provider: "azure" as const,
    account: settings.account,
    endpoint,
    container: settings.container,
    keyRoot,
    storageNamespaceSha256: createHash("sha256").update(canonical, "utf8").digest("hex"),
  });
}
