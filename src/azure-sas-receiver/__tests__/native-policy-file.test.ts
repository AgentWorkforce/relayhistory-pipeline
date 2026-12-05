import { expect, test } from "bun:test";
import { chmodSync, closeSync, fstatSync, lstatSync, mkdtempSync, mkdirSync, openSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { assertPolicyFileMetadata, assertPolicyPathIdentity, readProtectedPolicy } from "../../../scripts/azure-sas-native-issuer.ts";

const policy = { schema: "azure-native-sas-issuer-policy/v1",
  tenantId: "00000000-0000-4000-8000-000000000001",
  principalId: "00000000-0000-4000-8000-000000000002",
  subscriptionId: "00000000-0000-4000-8000-000000000003",
  profiles: [{ account: "exampleaccount", container: "sessions", permissions: "r", maxMinutes: 15 }] };
function fixture() {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), "native-policy-trust-")));
  const path = join(dir, "policy.json");
  writeFileSync(path, JSON.stringify(policy), { mode: 0o600 });
  return { dir, path, close: () => rmSync(dir, { recursive: true }) };
}
test("valid installed policy is a trusted-owner 0600 regular file in a protected directory", () => {
  const f = fixture();
  try {
    expect(lstatSync(f.path).uid).toBe(process.geteuid!());
    expect(lstatSync(f.path).mode & 0o777).toBe(0o600);
    expect(lstatSync(f.dir).mode & 0o777).toBe(0o700);
    expect(readProtectedPolicy(f.path)).toEqual(policy);
    chmodSync(f.path, 0o644); // Public identity configuration may be readable.
    expect(readProtectedPolicy(f.path)).toEqual(policy);
  } finally { f.close(); }
});
test.each([0o620, 0o602, 0o666])("group/world-writable policy mode %i refuses before acquisition", mode => {
  const f = fixture();
  try { chmodSync(f.path, mode); expect(() => readProtectedPolicy(f.path)).toThrow("Azure SAS issuance unavailable"); }
  finally { f.close(); }
});
test("foreign owners and nonregular/oversized metadata are not trusted", () => {
  const uid = process.geteuid!();
  const valid = { regular: true, uid, mode: 0o100600, size: 200 };
  expect(() => assertPolicyFileMetadata(valid, uid)).not.toThrow();
  expect(() => assertPolicyFileMetadata({ ...valid, uid: 0 }, uid)).not.toThrow();
  for (const patch of [{ uid: uid + 1 }, { uid: -1 }, { regular: false }, { size: 0 }, { size: 65537 }]) {
    expect(() => assertPolicyFileMetadata({ ...valid, ...patch }, uid)).toThrow("Azure SAS issuance unavailable");
  }
});
test("checked policy pathname must identify the actual opened file", () => {
  const f = fixture(); let fd: number | undefined;
  try {
    const other = join(f.dir, "other-policy.json"); writeFileSync(other, JSON.stringify(policy), { mode: 0o600 });
    fd = openSync(f.path, "r");
    const opened = fstatSync(fd, { bigint: true });
    expect(() => assertPolicyPathIdentity(opened, lstatSync(f.path, { bigint: true }))).not.toThrow();
    expect(() => assertPolicyPathIdentity(opened, lstatSync(other, { bigint: true }))).toThrow("Azure SAS issuance unavailable");
  } finally { if (fd !== undefined) closeSync(fd); f.close(); }
});
test("writable nonsticky ancestry, symlinks and noncanonical configured paths refuse", () => {
  const f = fixture();
  try {
    chmodSync(f.dir, 0o777);
    expect(() => readProtectedPolicy(f.path)).toThrow("Azure SAS issuance unavailable");
    chmodSync(f.dir, 0o700);
    const alias = join(f.dir, "alias.json"); symlinkSync(f.path, alias);
    expect(() => readProtectedPolicy(alias)).toThrow();
    expect(() => readProtectedPolicy(f.dir + "/./policy.json")).toThrow("Azure SAS issuance unavailable");
    const aliasDir = join(f.dir, "alias-dir"); symlinkSync(f.dir, aliasDir);
    expect(() => readProtectedPolicy(join(aliasDir, "policy.json"))).toThrow("Azure SAS issuance unavailable");
  } finally { f.close(); }
});
test("a foreign-writable ancestor cannot hide behind a protected immediate parent", () => {
  const f = fixture();
  try {
    const protectedChild = join(f.dir, "child"); mkdirSync(protectedChild, { mode: 0o700 });
    const path = join(protectedChild, "policy.json"); writeFileSync(path, JSON.stringify(policy), { mode: 0o600 });
    chmodSync(f.dir, 0o777);
    expect(() => readProtectedPolicy(path)).toThrow("Azure SAS issuance unavailable");
  } finally { f.close(); }
});
test("FIFO policy startup refuses without a writer or credential-tool invocation", () => {
  const f = fixture();
  try {
    const fifo = join(f.dir, "policy.fifo");
    const made = spawnSync("/usr/bin/mkfifo", [fifo], { timeout: 2000 });
    expect(made.status).toBe(0);
    const cli = fileURLToPath(new URL("../../../scripts/azure-sas-native-issuer.ts", import.meta.url));
    const child = spawnSync(process.execPath, [cli, "--policy", fifo, "--az", "/must-not-run-azure"],
      { input: "{}", encoding: "utf8", timeout: 3000 });
    expect(child.error).toBeUndefined(); expect(child.status).toBe(1);
    expect(child.stdout).toBe(""); expect(child.stderr).toBe("Azure SAS issuance unavailable\n");
    expect(dirname(fifo)).toBe(f.dir);
  } finally { f.close(); }
});
