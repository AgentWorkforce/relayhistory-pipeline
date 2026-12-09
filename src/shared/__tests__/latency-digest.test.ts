import { describe, expect, test } from "bun:test";
import { LATENCY_DIGEST_WORKSPACE_IDS_VAR, latencyDigestField, latencyDigestWorkspacesFromEnv, normalizeContentSha256 } from "../latency-digest.ts";
import { ALLOWED_LOG_FIELDS, CONTENT_SHA256_SHAPE, logLine, sanitizeLogField } from "../log.ts";

// Obviously fake workspace ids.
const A = "00000000-0000-4000-8000-00000000000a";
const B = "00000000-0000-4000-8000-00000000000b";
const HEX = "0123456789abcdef".repeat(4);

describe("LATENCY_DIGEST_WORKSPACE_IDS (same-upload latency v3)", () => {
  test("parsed once: comma-separated, trimmed, lowercased, empties ignored; unset or blank is the empty set", () => {
    expect(LATENCY_DIGEST_WORKSPACE_IDS_VAR).toBe("LATENCY_DIGEST_WORKSPACE_IDS");
    expect([...latencyDigestWorkspacesFromEnv({ LATENCY_DIGEST_WORKSPACE_IDS: ` ${A.toUpperCase()} ,, ${B},${A} , ` })]).toEqual([A, B]);
    for (const env of [{}, { LATENCY_DIGEST_WORKSPACE_IDS: "" }, { LATENCY_DIGEST_WORKSPACE_IDS: " " }, { LATENCY_DIGEST_WORKSPACE_IDS: " , ,," }])
      expect(latencyDigestWorkspacesFromEnv(env).size).toBe(0);
  });

  test("the digest normalizes to lowercase 64 hex (a leading \\x stripped) or nothing", () => {
    expect(normalizeContentSha256(HEX)).toBe(HEX);
    expect(normalizeContentSha256(HEX.toUpperCase())).toBe(HEX);
    expect(normalizeContentSha256(`\\x${HEX}`)).toBe(HEX);
    expect(normalizeContentSha256(`\\X${HEX}`)).toBeUndefined();
    for (const bad of ["", "\\x", HEX.slice(1), `${HEX}0`, `0x${HEX}`, ` ${HEX}`, `${HEX}\n`, "g".repeat(64), `\\x\\x${HEX}`, 1, null, undefined, {}, [HEX]])
      expect(normalizeContentSha256(bad)).toBeUndefined();
  });

  test("the field: only for an allow-listed workspace (compared lowercased) with a valid digest; never throws", () => {
    const allow = latencyDigestWorkspacesFromEnv({ LATENCY_DIGEST_WORKSPACE_IDS: A });
    expect(latencyDigestField(allow, A, HEX)).toEqual({ content_sha256: HEX });
    expect(latencyDigestField(allow, A.toUpperCase(), `\\x${HEX.toUpperCase()}`)).toEqual({ content_sha256: HEX });
    expect(latencyDigestField(allow, B, HEX)).toEqual({});
    expect(latencyDigestField(allow, A, "not a digest")).toEqual({});
    expect(latencyDigestField(allow, A, undefined)).toEqual({});
    expect(latencyDigestField(allow, undefined, HEX)).toEqual({});
    expect(latencyDigestField(allow, 7, HEX)).toEqual({});
    expect(latencyDigestField(new Set(), A, HEX)).toEqual({});
    expect(latencyDigestField(undefined, A, HEX)).toEqual({});
  });

  test("log.ts: content_sha256 is allowlisted as 64 lowercase hex only, anything else dropped at the logger", () => {
    expect(ALLOWED_LOG_FIELDS.has("content_sha256")).toBe(true);
    expect(CONTENT_SHA256_SHAPE.source).toBe("^[0-9a-f]{64}$");
    expect(sanitizeLogField("content_sha256", HEX)).toBe(HEX);
    for (const bad of [HEX.toUpperCase(), `\\x${HEX}`, HEX.slice(1), "secret text", 42, null, true])
      expect(sanitizeLogField("content_sha256", bad)).toBeUndefined();
    expect(JSON.parse(logLine("info", "pointer indexed", { content_sha256: HEX })).content_sha256).toBe(HEX);
    expect("content_sha256" in JSON.parse(logLine("info", "pointer indexed", { content_sha256: "PLANTED text" }))).toBe(false);
  });
});
