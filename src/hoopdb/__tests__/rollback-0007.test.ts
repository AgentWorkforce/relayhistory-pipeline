/** The single-transaction builder for the 96bulls 0007 full-H2 rollback (src/hoopdb/rollback-0007.ts): no database. */
import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  ALREADY_ROLLED_BACK_SQLSTATE, classifySurface, combinedRollbackSql, reconcileRollback, rollbackBody, ROLLBACK_0007_FILES,
  ROLLBACK_LEDGER_ROWS, ROLLBACK_SURFACE, type RollbackReadback,
} from "../rollback-0007.ts";

const ROOT = join(import.meta.dir, "../../..");

test("the combined rollback is one transaction around the four pinned bodies, in order", () => {
  const sql = combinedRollbackSql(ROOT);
  const lines = sql.split("\n");
  expect(lines.filter((l) => l === "BEGIN ISOLATION LEVEL READ COMMITTED;")).toHaveLength(1);
  expect(lines.filter((l) => l === "COMMIT;")).toHaveLength(1);
  expect(lines[0]).toBe("BEGIN ISOLATION LEVEL READ COMMITTED;");
  expect(lines.filter((l) => l !== "").at(-1)).toBe("COMMIT;");
  // The census guard opens the transaction, under the migrator lock, before the first body.
  const guard = sql.indexOf("DO $census_0007$");
  expect(guard).toBeGreaterThan(sql.indexOf("SELECT pg_advisory_xact_lock(961996,1);"));
  const order = ROLLBACK_0007_FILES.map((f) => sql.indexOf(`-- ${f.path}`));
  expect(order.every((i) => i > guard)).toBe(true);
  expect(order.every((i) => i > 0)).toBe(true);
  expect([...order].sort((a, b) => a - b)).toEqual(order);
});

test("0007 rollback: every file must be its exact reviewed bytes, with exactly one outer transaction to unwrap", () => {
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

test("the named rollback surface: 4 ledger rows and 40 relation-qualified objects; complete / absent / partial", () => {
  expect(ROLLBACK_SURFACE).toHaveLength(44);
  expect(new Set(ROLLBACK_SURFACE.map((s) => s.what)).size).toBe(44);
  for (const n of ROLLBACK_LEDGER_ROWS) expect(ROLLBACK_SURFACE.map((s) => s.what)).toContain(`ledger ${n}`);
  for (const t of ROLLBACK_SURFACE.filter((s) => s.what.startsWith("trigger "))) expect(t.present).toContain("tgrelid=to_regclass(");
  const rows = (present: (w: string) => boolean) => ROLLBACK_SURFACE.map((s) => ({ what: s.what, present: present(s.what) }));
  expect(classifySurface(rows(() => true)).state).toBe("complete");
  expect(classifySurface(rows(() => false)).state).toBe("absent");
  const gateOnly = classifySurface(rows((w) => w === "fn sessions.summary_erase_statement_gate()"));
  expect(gateOnly).toEqual({ state: "partial", present: ["fn sessions.summary_erase_statement_gate()"], missing: expect.any(Array) });
  expect(() => classifySurface(rows(() => true).slice(1))).toThrow("expected 44");
});

test("0007 rollback: the tool's verdict comes from the reconciliation readback, never from the error alone", () => {
  const all = (present: boolean) => classifySurface(ROLLBACK_SURFACE.map((s) => ({ what: s.what, present })));
  const h3: RollbackReadback = { census: all(true), ledger: ROLLBACK_LEDGER_ROWS.map((name) => ({ name, sha256: "x" })),
    marker: [{ generation: "g3", status: "pass" }] };
  const rolled: RollbackReadback = { census: all(false), ledger: [], marker: [{ generation: "g3", status: "pending" }] };
  const partial: RollbackReadback = { ...h3, census: classifySurface(ROLLBACK_SURFACE.map((s, i) => ({ what: s.what, present: i > 0 }))) };
  // COMMIT seen and the readback agrees.
  expect(reconcileRollback(h3, rolled)).toEqual({ outcome: "rolled_back", exit: 0 });
  // COMMIT seen but the readback disagrees: unknown, never success.
  expect(reconcileRollback(h3, h3)).toMatchObject({ outcome: "unknown", exit: 4 });
  // A refusal, and the readback equals the one before: nothing changed.
  expect(reconcileRollback(h3, h3, { code: "55000" })).toEqual({ outcome: "refused_unchanged", exit: 3 });
  expect(reconcileRollback(h3, h3, { code: "2BP01" })).toEqual({ outcome: "refused_unchanged", exit: 3 });
  // A lost connection after COMMIT: the readback shows the committed rollback.
  expect(reconcileRollback(h3, rolled, {})).toMatchObject({ outcome: "rolled_back", exit: 0, note: expect.stringContaining("committed") });
  // A lost connection with any other state, or a changed marker: unknown.
  expect(reconcileRollback(h3, partial, {})).toMatchObject({ outcome: "unknown", exit: 4 });
  expect(reconcileRollback(h3, { ...h3, marker: [{ generation: "g3", status: "pending" }] }, { code: "57P01" })).toMatchObject({ outcome: "unknown", exit: 4 });
  // The classified no-op only when the readback is absent and unchanged.
  expect(reconcileRollback(rolled, rolled, { code: ALREADY_ROLLED_BACK_SQLSTATE })).toEqual({ outcome: "already_rolled_back", exit: 0 });
  expect(reconcileRollback(partial, partial, { code: ALREADY_ROLLED_BACK_SQLSTATE })).toMatchObject({ outcome: "unknown", exit: 4 });
});
