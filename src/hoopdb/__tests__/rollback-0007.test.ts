/** The single-transaction builder for the 96bulls 0007 full-H2 rollback (src/hoopdb/rollback-0007.ts): no database. */
import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { combinedRollbackSql, rollbackBody, ROLLBACK_0007_FILES } from "../rollback-0007.ts";

const ROOT = join(import.meta.dir, "../../..");

test("the combined rollback is one transaction around the four pinned bodies, in order", () => {
  const sql = combinedRollbackSql(ROOT);
  const lines = sql.split("\n");
  expect(lines.filter((l) => l === "BEGIN ISOLATION LEVEL READ COMMITTED;")).toHaveLength(1);
  expect(lines.filter((l) => l === "COMMIT;")).toHaveLength(1);
  expect(lines[0]).toBe("BEGIN ISOLATION LEVEL READ COMMITTED;");
  expect(lines.filter((l) => l !== "").at(-1)).toBe("COMMIT;");
  const order = ROLLBACK_0007_FILES.map((f) => sql.indexOf(`-- ${f.path}`));
  expect(order.every((i) => i > 0)).toBe(true);
  expect([...order].sort((a, b) => a - b)).toEqual(order);
});

test("every file must be its exact reviewed bytes, with exactly one outer transaction to unwrap", () => {
  for (const f of ROLLBACK_0007_FILES) {
    const text = readFileSync(join(ROOT, f.path), "utf8");
    expect(rollbackBody(text, f.path, f.sha256)).not.toContain("BEGIN ISOLATION LEVEL READ COMMITTED;");
    expect(() => rollbackBody(`${text}\n-- tampered`, f.path, f.sha256)).toThrow("is not the reviewed file");
  }
  // A file whose wrapper is not exactly one outer BEGIN ... final COMMIT is refused even with a matching digest.
  const bare = "SELECT 1;\n";
  const sha = new Bun.CryptoHasher("sha256").update(bare).digest("hex");
  expect(() => rollbackBody(bare, "x.sql", sha)).toThrow("exactly one outer transaction");
  const twice = "BEGIN ISOLATION LEVEL READ COMMITTED;\nSELECT 1;\nCOMMIT;\nCOMMIT;\n";
  expect(() => rollbackBody(twice, "y.sql", new Bun.CryptoHasher("sha256").update(twice).digest("hex"))).toThrow("exactly one outer transaction");
});
