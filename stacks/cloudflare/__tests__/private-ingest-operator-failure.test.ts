import { describe, expect, test } from "bun:test";
import {
  OPERATOR_FAILURE_MAX_BYTES,
  operatorFailureText,
} from "../../../scripts/private-ingest-operator.ts";

const TOKEN = "cf-api-token-0123456789abcdef";
const STATE = "state-token-zyxwvutsrqponm";

describe("operatorFailureText", () => {
  test("names the error and its causes, with stack frames", () => {
    const root = new TypeError("fetch refused: PUT /workers/scripts/x");
    const top = new Error("apply failed", { cause: root });
    const text = operatorFailureText(top, [TOKEN, STATE]);
    expect(text).toContain("Error: apply failed");
    expect(text).toContain("caused by: TypeError: fetch refused: PUT /workers/scripts/x");
    expect(text).toMatch(/\[at [^\]]*:\d+:\d+/u);
  });

  test("redacts secret values, bearer and authorization values, UUIDs and long hex", () => {
    const err = new Error(
      `token ${TOKEN} state ${STATE} Authorization: Bearer abc.def.ghi ` +
        `authorization=sekret-value org 1b2c3d4e-0000-4a4a-8b8b-0123456789ab ` +
        `acct ${"a".repeat(32)}`,
    );
    const text = operatorFailureText(err, [TOKEN, STATE, undefined]);
    expect(text).not.toContain(TOKEN);
    expect(text).not.toContain(STATE);
    expect(text).not.toContain("abc.def.ghi");
    expect(text).not.toContain("sekret-value");
    expect(text).not.toContain("1b2c3d4e-0000-4a4a-8b8b-0123456789ab");
    expect(text).not.toContain("a".repeat(32));
    expect(text).toContain("[redacted-secret]");
    expect(text).toContain("[uuid]");
    expect(text).toContain("[hex]");
  });

  test("ignores short or missing secrets rather than redacting everything", () => {
    const text = operatorFailureText(new Error("plain failure"), ["", "abc", undefined]);
    expect(text).toContain("plain failure");
  });

  test("bounds the output and stops on cause cycles", () => {
    const a = new Error("x".repeat(20000));
    (a as { cause?: unknown }).cause = a;
    const cyclic = operatorFailureText(a, []);
    expect(cyclic.split("caused by:").length).toBe(1);
    let chain: Error | undefined;
    for (let i = 0; i < 8; i++) chain = new Error(`q${i}`.repeat(1000), { cause: chain });
    const text = operatorFailureText(chain, []);
    expect(Buffer.byteLength(text)).toBeLessThanOrEqual(OPERATOR_FAILURE_MAX_BYTES + 32);
    // At most five errors of the chain, each message capped on its own.
    expect(text.split("caused by:").length).toBe(5);
    expect(text.split("[message truncated]").length).toBe(6);
  });

  test("describes non-Error rejections without throwing", () => {
    expect(operatorFailureText({ code: "E1" }, [])).toBe('non-error: {"code":"E1"}');
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    expect(operatorFailureText(circular, [])).toContain("non-error: [object Object]");
    expect(operatorFailureText("boom", [])).toBe("non-error: boom");
  });

  test("strips control characters so one failure is one log line", () => {
    expect(operatorFailureText(new Error("a\nb\u001b[31mc"), [])).not.toMatch(/[\n\u001b]/u);
  });
});

describe("operatorFailureText keeps the root cause and closes redaction gaps", () => {
  test("a very long first message cannot hide the root cause", () => {
    const root = new Error("ROOT CAUSE");
    const top = new Error("s".repeat(9000), { cause: root });
    const text = operatorFailureText(top, []);
    expect(text).toContain("ROOT CAUSE");
    expect(text).toContain("[message truncated]");
  });

  test("redacts Basic credentials, URL userinfo and the URL-encoded form of a secret", () => {
    const secret = "tok+en/with=chars123";
    const err = new Error(
      `Authorization: Basic dXNlcjpwYXNz postgres://user:hunter22@db.example:5432/x ${encodeURIComponent(secret)}`,
    );
    const text = operatorFailureText(err, [secret]);
    expect(text).not.toContain("dXNlcjpwYXNz");
    expect(text).not.toContain("hunter22");
    expect(text).not.toContain(encodeURIComponent(secret));
  });

  test("shows AggregateError members", () => {
    const text = operatorFailureText(new AggregateError([new Error("first inner"), "second inner"], "several"), []);
    expect(text).toContain("aggregate member: Error: first inner");
    expect(text).toContain("aggregate member: second inner");
  });
});

describe("operatorFailureText redacts before capping", () => {
  const SECRET = "Zk9pQ2xVbW5YcUF3RXJUeVVpT3BBc0RmR2hKa0xtTm9QcVI"; // 47 chars, not hex
  const HEX = "0123456789abcdef0123456789abcdef01234567";
  const leaks = (text: string, value: string) => {
    for (let len = 8; len <= value.length; len++)
      for (let start = 0; start + len <= value.length; start++)
        if (text.includes(value.slice(start, start + len))) return value.slice(start, start + len);
    return null;
  };
  test("a secret or hex id straddling the per-message cap leaks no 8-character piece", () => {
    for (const [value, secrets] of [[SECRET, [SECRET]], [HEX, []]] as const)
      for (let offset = 600 - value.length - 2; offset <= 602; offset++) {
        const msg = "m".repeat(Math.max(0, offset)) + " " + value + " tail";
        const top = new Error(msg, { cause: new Error(msg) });
        const agg = new AggregateError([new Error(msg), msg], msg);
        for (const err of [top, agg, msg])
          expect(leaks(operatorFailureText(err, secrets), value)).toBeNull();
      }
  });
});
