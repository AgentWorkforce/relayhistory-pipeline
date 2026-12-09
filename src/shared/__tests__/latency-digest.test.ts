import { describe, expect, test } from "bun:test";
import {
  LATENCY_DIGEST_EVENTS, LATENCY_DIGEST_WORKSPACE_IDS_VAR, LatencyDigestAllowList, LatencyDigestToken,
  latencyDigestField, latencyDigestWorkspacesFromEnv, normalizeContentSha256,
} from "../latency-digest.ts";
import { ALLOWED_LOG_FIELDS, latencyDigestFieldFor, logLine, sanitizeLogField } from "../log.ts";
import { spanAttrs } from "../telemetry.ts";

// Obviously fake workspace ids.
const A = "00000000-0000-4000-8000-00000000000a";
const B = "00000000-0000-4000-8000-00000000000b";
const HEX = "0123456789abcdef".repeat(4);
const allow = (value?: string) => latencyDigestWorkspacesFromEnv(value === undefined ? {} : { LATENCY_DIGEST_WORKSPACE_IDS: value });
const line = (message: string, fields: Record<string, unknown>) => JSON.parse(logLine("info", message, fields)) as Record<string, unknown>;

describe("LATENCY_DIGEST_WORKSPACE_IDS (latency correlation digest, v3)", () => {
  test("parsed once: comma-separated, trimmed, lowercased, empties ignored; unset or blank is empty", () => {
    expect(LATENCY_DIGEST_WORKSPACE_IDS_VAR).toBe("LATENCY_DIGEST_WORKSPACE_IDS");
    expect(allow(` ${A.toUpperCase()} ,, ${B},${A} , `).ids()).toEqual([A, B]);
    for (const value of [undefined, "", " ", " , ,,"]) expect(allow(value).size).toBe(0);
    expect(allow(A).has(A.toUpperCase())).toBe(true);
    expect(allow(A).has(B)).toBe(false);
    expect(allow(A).has(7)).toBe(false);
  });

  test("the digest normalizes to lowercase 64 hex (a leading \\x stripped) or nothing", () => {
    expect(normalizeContentSha256(HEX)).toBe(HEX);
    expect(normalizeContentSha256(HEX.toUpperCase())).toBe(HEX);
    expect(normalizeContentSha256(`\\x${HEX}`)).toBe(HEX);
    expect(normalizeContentSha256(`\\X${HEX}`)).toBeUndefined();
    for (const bad of ["", "\\x", HEX.slice(1), `${HEX}0`, `0x${HEX}`, ` ${HEX}`, `${HEX}\n`, "g".repeat(64), `\\x\\x${HEX}`, 1, null, undefined, {}, [HEX]])
      expect(normalizeContentSha256(bad)).toBeUndefined();
  });

  test("a token only for an allow-listed workspace with a valid digest; never throws", () => {
    const token = latencyDigestField(allow(A), A.toUpperCase(), `\\x${HEX.toUpperCase()}`).content_sha256;
    expect(LatencyDigestToken.hexOf(token)).toBe(HEX);
    expect(latencyDigestField(allow(A), B, HEX)).toEqual({});
    expect(latencyDigestField(allow(A), A, "not a digest")).toEqual({});
    expect(latencyDigestField(allow(A), A, undefined)).toEqual({});
    expect(latencyDigestField(allow(A), undefined, HEX)).toEqual({});
    expect(latencyDigestField(allow(), A, HEX)).toEqual({});
    expect(latencyDigestField(undefined, A, HEX)).toEqual({});
  });

  test("neither class can be forged: a plain Set or look-alike list mints nothing; the constructors refuse without the module's mint", () => {
    expect(latencyDigestField(new Set([A]) as never, A, HEX)).toEqual({});
    expect(latencyDigestField({ size: 1, has: () => true } as never, A, HEX)).toEqual({});
    expect(latencyDigestField(Object.create(LatencyDigestAllowList.prototype) as never, A, HEX)).toEqual({});
    expect(() => new LatencyDigestAllowList(Symbol("latency-digest-mint") as never, new Set([A]))).toThrow(TypeError);
    expect(() => new LatencyDigestToken(Symbol("latency-digest-mint") as never, HEX)).toThrow(TypeError);
    expect(LatencyDigestToken.hexOf(HEX)).toBeUndefined();
    expect(LatencyDigestToken.hexOf(Object.create(LatencyDigestToken.prototype))).toBeUndefined();
    expect(LatencyDigestToken.hexOf({ hex: HEX })).toBeUndefined();
  });

  test("a token never serializes: JSON drops it and String() names no value", () => {
    const token = latencyDigestField(allow(A), A, HEX).content_sha256!;
    expect(JSON.stringify({ content_sha256: token })).toBe("{}");
    expect(String(token)).not.toContain(HEX);
  });
});

describe("log.ts: content_sha256 fails closed except from a token on the two latency events", () => {
  const token = () => latencyDigestField(allow(A), A, HEX).content_sha256;

  test("it is not a generic field: not allowlisted, dropped by sanitizeLogField and from spans", () => {
    expect(ALLOWED_LOG_FIELDS.has("content_sha256")).toBe(false);
    expect(sanitizeLogField("content_sha256", HEX)).toBeUndefined();
    expect(sanitizeLogField("content_sha256", token())).toBeUndefined();
    expect(spanAttrs({ content_sha256: HEX })).toEqual({});
    expect(spanAttrs({ content_sha256: token() })).toEqual({});
  });

  test("the two events carry it from a genuine token", () => {
    expect([...LATENCY_DIGEST_EVENTS].sort()).toEqual(["pointer indexed", "summary first ready"]);
    for (const message of LATENCY_DIGEST_EVENTS) {
      expect(line(message, { content_sha256: token(), revision: 1 })).toMatchObject({ message, content_sha256: HEX, revision: 1 });
      expect(latencyDigestFieldFor(message, token())).toBe(HEX);
    }
  });

  test("direct generic calls fail closed: a plain string, even well-shaped, on the very events", () => {
    for (const message of LATENCY_DIGEST_EVENTS)
      for (const value of [HEX, `\\x${HEX}`, HEX.toUpperCase(), { hex: HEX }, Object.create(LatencyDigestToken.prototype), [HEX]])
        expect("content_sha256" in line(message, { content_sha256: value })).toBe(false);
  });

  test("unrelated events fail closed, even with a genuine token", () => {
    for (const message of ["session indexed", "search index reconciled", "bob costas summary", "pointer indexed ", "Pointer indexed", "summary first ready!"])
      expect("content_sha256" in line(message, { content_sha256: token() })).toBe(false);
  });

  test("an unlisted workspace or the variable unset mints no token, so the line has no field", () => {
    for (const set of [allow(B), allow(), allow(""), allow(" , ")])
      expect("content_sha256" in line("pointer indexed", { ...latencyDigestField(set, A, HEX), revision: 1 })).toBe(false);
  });
});
