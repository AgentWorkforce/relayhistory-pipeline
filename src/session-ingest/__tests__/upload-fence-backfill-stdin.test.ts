/**
 * The backfill's stdin bound (scripts/upload-fence-backfill.ts readFirstLineBounded): the first JSON line is limited to
 * STDIN_LINE_MAX_BYTES raw UTF-8 bytes (excluding the newline), counted WHILE it is read, before any parse or database
 * connection. Synthetic inputs only.
 */
import { expect, setDefaultTimeout, test } from "bun:test";
import { join } from "node:path";
import { readFirstLineBounded, STDIN_LINE_MAX_BYTES } from "../../../scripts/upload-fence-backfill.ts";

setDefaultTimeout(60_000);
const enc = new TextEncoder();
const MAX = STDIN_LINE_MAX_BYTES;

/** A byte source that yields `input` in pieces of at most `piece` bytes (and never more than the buffer it is given). */
function source(input: Uint8Array, piece: number) {
  let at = 0, calls = 0;
  const read = (buf: Uint8Array) => {
    calls++;
    const n = Math.min(piece, buf.length, input.length - at);
    buf.set(input.subarray(at, at + n));
    at += n;
    return n;
  };
  return { read, consumed: () => at, calls: () => calls };
}
const code = (fn: () => unknown) => { try { fn(); return null; } catch (e) { return (e as Error).message; } };
const cat = (...parts: (string | Uint8Array)[]) => {
  const bs = parts.map((p) => (typeof p === "string" ? enc.encode(p) : p));
  const out = new Uint8Array(bs.reduce((n, b) => n + b.length, 0));
  let at = 0;
  for (const b of bs) { out.set(b, at); at += b.length; }
  return out;
};

test("the limit is 65,536 raw bytes, excluding the newline", () => {
  expect(MAX).toBe(65_536);
});

test("exactly the limit passes; one byte more refuses (terminated and unterminated)", () => {
  for (const piece of [1, 7, 16 * 1024, 1 << 20]) {
    expect(readFirstLineBounded(source(cat("a".repeat(MAX), "\n", "ignored"), piece).read)).toBe("a".repeat(MAX));
    expect(readFirstLineBounded(source(cat("a".repeat(MAX)), piece).read)).toBe("a".repeat(MAX)); // no newline: to EOF
    expect(code(() => readFirstLineBounded(source(cat("a".repeat(MAX + 1), "\n"), piece).read))).toBe("stdin_too_large");
    expect(code(() => readFirstLineBounded(source(cat("a".repeat(MAX + 1)), piece).read))).toBe("stdin_too_large");
  }
});

test("bytes, not UTF-16 code units: multi-byte characters count by their UTF-8 length, also split across reads", () => {
  // 2-, 3- and 4-byte characters, each placed so a 7-byte or 16 KiB read splits it.
  for (const ch of ["é", "€", "😀"]) {
    const w = enc.encode(ch).length;
    const fits = "a".repeat(MAX - w) + ch; // exactly MAX bytes
    const over = "a".repeat(MAX - w + 1) + ch; // MAX + 1 bytes, but fewer than MAX + 1 UTF-16 code units
    expect(over.length).toBeLessThanOrEqual(MAX); // the old check (line.length > 64 KiB) would have passed it
    for (const piece of [7, 16 * 1024 - 1, 16 * 1024]) {
      expect(readFirstLineBounded(source(cat(fits, "\n"), piece).read)).toBe(fits);
      expect(code(() => readFirstLineBounded(source(cat(over, "\n"), piece).read))).toBe("stdin_too_large");
    }
  }
  // A JSON payload with a multi-byte value decodes intact across a split.
  const json = JSON.stringify({ dbUrl: "postgresql://u:pä€😀@h:5432/d" });
  expect(readFirstLineBounded(source(cat(json, "\n"), 3).read)).toBe(json);
});

test("stops at the first newline: nothing after it is read past the chunk that held it", () => {
  const src = source(cat('{"dbUrl":"x"}', "\n", "z".repeat(10 * MAX)), 16 * 1024);
  expect(readFirstLineBounded(src.read)).toBe('{"dbUrl":"x"}');
  expect(src.calls()).toBe(1);
  expect(src.consumed()).toBeLessThanOrEqual(16 * 1024);
});

test("an oversized unterminated line refuses early, without waiting for the end of input", () => {
  let delivered = 0;
  const endless = (buf: Uint8Array) => { buf.fill(0x61); delivered += buf.length; return buf.length; }; // never 0, never a newline
  expect(code(() => readFirstLineBounded(endless))).toBe("stdin_too_large");
  expect(delivered).toBeLessThanOrEqual(MAX + 16 * 1024);
});

test("a leading UTF-8 BOM is preserved, as readFileSync(0, \"utf8\") preserved it (JSON.parse then refuses it)", () => {
  const bom = new Uint8Array([0xef, 0xbb, 0xbf]);
  for (const piece of [1, 2, 16 * 1024]) {
    const line = readFirstLineBounded(source(cat(bom, '{"dbUrl":"postgresql://u:p@h:5432/d"}', "\n"), piece).read);
    expect(line.charCodeAt(0)).toBe(0xfeff);
    expect(line).toBe(new TextDecoder("utf-8", { ignoreBOM: true }).decode(cat(bom, '{"dbUrl":"postgresql://u:p@h:5432/d"}')));
    expect(() => JSON.parse(line)).toThrow();
  }
  // The BOM's 3 bytes count toward the limit.
  expect(code(() => readFirstLineBounded(source(cat(bom, "a".repeat(MAX - 2)), 7).read))).toBe("stdin_too_large");
  expect(readFirstLineBounded(source(cat(bom, "a".repeat(MAX - 3)), 7).read).length).toBe(MAX - 3 + 1);
});

test("invalid UTF-8 refuses stdin_invalid; the input is never echoed", () => {
  expect(code(() => readFirstLineBounded(source(new Uint8Array([0x7b, 0xc3, 0x0a]), 2).read))).toBe("stdin_invalid");
  expect(code(() => readFirstLineBounded(source(new Uint8Array([0xff, 0xfe]), 1).read))).toBe("stdin_invalid");
  // An empty input is the empty line (the caller's JSON.parse then refuses stdin_invalid, as before).
  expect(readFirstLineBounded(source(new Uint8Array(), 1).read)).toBe("");
});

/** The script itself, as the workflow runs it: config first, then the bounded stdin, never a database for these inputs. */
async function runScript(write: (sink: { write(b: Uint8Array): unknown; end(): unknown }) => Promise<void>, close: boolean) {
  const script = join(import.meta.dir, "../../../scripts/upload-fence-backfill.ts");
  const proc = Bun.spawn([process.execPath, script, "--dry-run", "--bucket", "my-bucket"], {
    stdin: "pipe", stdout: "pipe", stderr: "pipe",
    env: { PATH: process.env.PATH ?? "", HOME: process.env.HOME ?? "", AWS_ACCESS_KEY_ID: "AKIASYNTHETIC0000000", AWS_SECRET_ACCESS_KEY: "synthetic" },
  });
  // The watchdog is armed BEFORE any write or flush, so a stalled writer cannot outlive it.
  const watchdog = setTimeout(() => proc.kill(), 30_000);
  try {
    const out = new Response(proc.stdout).text();
    await write(proc.stdin).catch(() => {});
    if (close) await Promise.resolve(proc.stdin.end()).catch(() => {});
    const [text, exit] = await Promise.all([out, proc.exited]);
    return { out: text.trim(), exit };
  } finally {
    clearTimeout(watchdog);
    await Promise.resolve(proc.stdin.end()).catch(() => {});
    proc.kill();
  }
}

test("the script refuses an oversized line that never ends, before end of input and before any database", async () => {
  // Keep writing past the limit without a newline; the script exits mid-stream, so a later write may fail (EPIPE):
  // that is the early refusal itself, not an error of the test.
  const r = await runScript(async (s) => {
    for (let i = 0; i < 8; i++) {
      try { s.write(enc.encode("a".repeat(32 * 1024))); await Promise.resolve((s as { flush?: () => unknown }).flush?.()); }
      catch { break; }
    }
  }, false);
  expect(r).toEqual({ out: JSON.stringify({ refused: "stdin_too_large" }), exit: 1 });
});

test("the script still refuses a BOM-prefixed, otherwise valid JSON line stdin_invalid, before any database", async () => {
  const r = await runScript(async (s) => { s.write(cat(new Uint8Array([0xef, 0xbb, 0xbf]), '{"dbUrl":"postgresql://u:p@h.invalid:5432/d"}', "\n")); }, true);
  expect(r).toEqual({ out: JSON.stringify({ refused: "stdin_invalid" }), exit: 1 });
});

test("the script passes the bound at exactly the limit (then refuses the non-JSON line), and refuses one byte over", async () => {
  const atLimit = await runScript(async (s) => { s.write(enc.encode("a".repeat(MAX) + "\n")); }, true);
  expect(atLimit).toEqual({ out: JSON.stringify({ refused: "stdin_invalid" }), exit: 1 });
  const over = await runScript(async (s) => { s.write(enc.encode("a".repeat(MAX - 1) + "é\n")); }, true);
  expect(over).toEqual({ out: JSON.stringify({ refused: "stdin_too_large" }), exit: 1 });
});
