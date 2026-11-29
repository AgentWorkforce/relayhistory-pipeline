import { describe, expect, test } from "bun:test";
import { azureStorageNamespace } from "../storage-namespace.ts";
import type { AzureBlobSettings } from "../azure-blob-settings.ts";

const destination = { account: "fxaccounta", container: "fx-container" };
const digest = (d: AzureBlobSettings = destination, root = "96bulls") => azureStorageNamespace(d, root).storageNamespaceSha256;

describe("trusted-writer Azure physical namespace v1", () => {
  test("pins canonical UTF8 domain/version/order and default endpoint", () => {
    const namespace = azureStorageNamespace(destination, "96bulls");
    expect(namespace.provider).toBe("azure");
    expect(namespace.endpoint).toBe("https://fxaccounta.blob.core.windows.net");
    expect(namespace.storageNamespaceSha256).toBe("d5e70790ab8d4a8507cca3265b5353496408202436bf803d77b5e426ec446d85");
    expect(Object.isFrozen(namespace)).toBe(true);
    expect(destination).toEqual({ account: "fxaccounta", container: "fx-container" });
  });
  test("explicit default, hostname case, default port and trailing slash normalize equally", () => {
    expect(digest({ ...destination, endpoint: "https://FXACCOUNTA.blob.core.windows.net:443///" })).toBe(digest());
    expect(digest({ ...destination, endpoint: "" })).toBe(digest());
    expect(digest({ ...destination, endpoint: "https://BLOB.example.invalid/" }))
      .toBe("bb30508bb282bc676978b0cfe96265eea623478603f011da6472c5b23c804546");
  });
  test.each([
    [{ account: "fxaccountb", container: "fx-container" }, "96bulls", "e7084322c9ffe0b7b59809a13c4a58f157277d33780771820dda5d14c55da8aa"],
    [{ ...destination, endpoint: "https://blob.example.invalid" }, "96bulls", "bb30508bb282bc676978b0cfe96265eea623478603f011da6472c5b23c804546"],
    [{ ...destination, endpoint: "https://blob.example.invalid/fxaccounta///" }, "96bulls", "607928fe364db6085d0cc8efb2b70d5e73b70727247af05aef9954f171fb7d35"],
    [{ ...destination, container: "fx-other" }, "96bulls", "162ba85bb57913493ecb82969f77470d0d3d87f15bfde6decabebf2feb213989"],
    [destination, "root2", "33fb860ac8296742c04ced432e76d413cd19f27174323c13c4703d35a36b9091"],
  ] as const)("distinguishes physical destination %#", (settings, root, expected) => {
    expect(digest(settings, root)).toBe(expected);
    expect(expected).not.toBe(digest());
  });
  test("local transport is explicit; custom port and path remain part of identity", () => {
    const settings = { ...destination, endpoint: "http://127.0.0.1:10000/fxaccounta" };
    expect(digest(settings)).not.toBe(digest({ ...settings, endpoint: "http://127.0.0.1:10001/fxaccounta" }));
    const cluster = { ...destination, endpoint: "http://blob.test.svc/fxaccounta" };
    expect(() => digest(cluster)).toThrow("storage_namespace_invalid");
    expect(azureStorageNamespace(cluster, "96bulls", { allowInClusterHttp: true }).endpoint).toBe(cluster.endpoint);
  });
  test.each([
    "https://blob.example.invalid?sig=synthetic", "https://blob.example.invalid?", "https://blob.example.invalid#",
    "https://synthetic@blob.example.invalid", " https://blob.example.invalid", "https://blob.example.invalid\n",
    "https://blob.example.invalid/otheraccount", "http://blob.example.invalid", "ftp://blob.example.invalid", "not-a-url",
    "https://blob.example.invalid/\u0000", "https://blob.example.invalid/\u001f", "https://blob.example.invalid/\u007f",
  ])("rejects unsafe or conflicting endpoint %# without echoing it", endpoint => {
    try { digest({ ...destination, endpoint }); throw Error("expected refusal"); }
    catch (error) { expect((error as Error).message).toBe("storage_namespace_invalid"); }
  });
  test.each(["", "../96bulls", "96bulls/org", "root with spaces", "r".repeat(65), "_root"])("rejects unsafe keyRoot %#", root => {
    expect(() => digest(destination, root)).toThrow("storage_namespace_invalid");
  });
  test.each([
    null, [], {}, { ...destination, account: "FXACCOUNT" }, { ...destination, container: "invalid_container" },
    { ...destination, storage_namespace_sha256: "a".repeat(64) }, { ...destination, provider: "s3" },
    { ...destination, accountKey: "synthetic-not-a-real-key" }, { ...destination, endpoint: 42 },
    Object.create(destination), { get account() { throw Error("synthetic getter must not be called"); }, container: "fx-container" },
  ].map(settings => ({ settings })))("rejects incomplete or externally stamped destination %#", ({ settings }) => {
    expect(() => digest(settings as unknown as AzureBlobSettings)).toThrow("storage_namespace_invalid");
  });
  test("has no ambient environment or mutable settings dependency", () => {
    const settings = { ...destination };
    const namespace = azureStorageNamespace(settings, "96bulls");
    settings.account = "fxaccountb";
    expect(namespace.account).toBe("fxaccounta");
    expect(namespace.storageNamespaceSha256).toBe(digest());
    // This constructor contains no secret settings. Extra fields fail closed.
    expect(JSON.stringify(namespace)).not.toContain("accountKey");
  });
});
