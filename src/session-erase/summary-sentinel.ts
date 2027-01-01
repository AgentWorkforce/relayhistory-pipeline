/**
 * The content-free summary sentinel (design: docs/design/operator-erase-summary-workers.md, rev 6).
 *
 * After an operator erase, the eraser keeps one current object at each summary key of every erased
 * session directory (`…/s={sid}/summary/{short,long}.json.enc`), so a summary write request that
 * was already sent with a fixed condition (`If-None-Match: *`, or `If-Match` on an eTag read before
 * the erase) can never land: the key exists, and its eTag is one no writer read. Bob Costas treats
 * this object as terminal on every HEAD and never replaces it.
 *
 * The body and metadata are constants: no customer content. The key keeps the path ids, which the
 * owner accepted for permanently erased sessions.
 */

/** Object metadata name and value marking the sentinel (values are ids and constants, never content). */
export const SUMMARY_SENTINEL_META = "summary-erased";
export const SUMMARY_SENTINEL_META_VALUE = "v1";
/**
 * A fresh body for each install: `{"erased":1,"n":"<32 hex>"}`. The random nonce is not customer content.
 * It makes the stored validator (the ETag, whether MD5 or an SSE-KMS opaque value) differ from any
 * validator a writer read before this install, and a reinstall changes it again. The marker is
 * authenticated by the metadata on HEAD plus the version id recorded at install, never by size or
 * ETag alone.
 */
export function newSummarySentinelBody(): Uint8Array {
  const nonce = Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, "0")).join("");
  return new TextEncoder().encode(`{"erased":1,"n":"${nonce}"}`);
}
/**
 * Every sentinel body has this length (a constant prefix plus a fixed-width nonce). Computed from a
 * fixed-width placeholder, never from newSummarySentinelBody(): this module is in the session-ingest
 * Worker bundle, and the Workers runtime refuses random values in global scope at script startup,
 * so calling it here made Cloudflare reject the upload (private-ingest deploy 53015825175).
 */
export const SUMMARY_SENTINEL_SIZE = new TextEncoder().encode(`{"erased":1,"n":"${"0".repeat(32)}"}`).byteLength;
export const SUMMARY_SENTINEL_CONTENT_TYPE = "application/json";

/** True when stored object metadata marks the sentinel. */
export function isSummarySentinel(metadata: Readonly<Record<string, string | undefined>> | undefined): boolean {
  return metadata?.[SUMMARY_SENTINEL_META] === SUMMARY_SENTINEL_META_VALUE;
}

/** The summary keys under one session directory prefix (ending in `/`), in C order. */
export function summarySentinelKeys(sessionDir: string): string[] {
  if (!sessionDir.endsWith("/")) throw new Error("summary sentinel: session directory must end with /");
  // The kinds of src/bob-costas/summary-objects.ts SUMMARY_KINDS (not imported: that module imports this one).
  return (["long", "short"] as const).map((kind) => `${sessionDir}summary/${kind}.json.enc`);
}
