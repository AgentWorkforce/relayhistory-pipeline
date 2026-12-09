/** The single-transaction builder for the 96bulls 0007 full-H2 rollback (src/hoopdb/rollback-0007.ts): no database. */
import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  ALREADY_ROLLED_BACK_SQLSTATE, classifySurface, combinedRollbackSql, reconcileRollback, rollbackBody, ROLLBACK_0007_FILES,
  ROLLBACK_LEDGER_ROWS, ROLLBACK_SURFACE, RollbackUnsettled, settledReadback, SURFACE_CENSUS_SQL, verifiedIdentity, type RollbackReadback,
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

test("the named 0007 rollback surface: 4 ledger rows and 40 objects; exact trigger binding; complete / absent / partial", () => {
  expect(ROLLBACK_SURFACE).toHaveLength(44);
  expect(new Set(ROLLBACK_SURFACE.map((s) => s.what)).size).toBe(44);
  for (const n of ROLLBACK_LEDGER_ROWS) expect(ROLLBACK_SURFACE.map((s) => s.what)).toContain(`ledger ${n}`);
  const triggers = ROLLBACK_SURFACE.filter((s) => s.what.startsWith("trigger "));
  expect(triggers).toHaveLength(6);
  for (const t of triggers) {
    // Exact: relation, function, ENABLED, events and level, no arguments. Trace: the name on ANY relation.
    for (const part of ["tgrelid=to_regclass(", "tgenabled='O'", "tgfoid=to_regprocedure(", "tgtype=", "tgnargs=0", "tgqual IS NULL",
      "cardinality(tgattr::int2[])=0", "tgconstraint=0", "tgoldtable IS NULL", "tgnewtable IS NULL"]) expect(t.present).toContain(part);
    expect(t.trace).not.toContain("tgrelid");
  }
  // Both 0007 gates: BEFORE INSERT OR UPDATE OR DELETE FOR EACH STATEMENT (2+4+8+16) on the gate function.
  for (const g of ["ingest_erase_fence_summary_lock on sessions.session_summaries", "ingest_erase_fence_verdict_lock on sessions.session_verdicts"]) {
    const t = triggers.find((x) => x.what === `trigger ${g}`)!;
    expect(t.present).toContain("tgtype=30");
    expect(t.present).toContain("to_regprocedure('sessions.summary_erase_statement_gate()')");
  }
  expect(SURFACE_CENSUS_SQL).toContain("AS o(what, present, trace)");
  const rows = (present: (w: string) => boolean, trace: (w: string) => boolean = present) =>
    ROLLBACK_SURFACE.map((s) => ({ what: s.what, present: present(s.what), trace: trace(s.what) }));
  expect(classifySurface(rows(() => true)).state).toBe("complete");
  expect(classifySurface(rows(() => false)).state).toBe("absent");
  const gateOnly = classifySurface(rows((w) => w === "fn sessions.summary_erase_statement_gate()"));
  expect(gateOnly).toEqual({ state: "partial", present: ["fn sessions.summary_erase_statement_gate()"], missing: expect.any(Array),
    traces: ["fn sessions.summary_erase_statement_gate()"] });
  // A trace alone (a disabled or mis-bound gate, or a same-named trigger elsewhere) is never absent and never complete.
  const g = "trigger ingest_erase_fence_verdict_lock on sessions.session_verdicts";
  expect(classifySurface(rows(() => false, (w) => w === g))).toMatchObject({ state: "partial", present: [], traces: [g] });
  expect(classifySurface(rows((w) => w !== g, () => true))).toMatchObject({ state: "partial", missing: [g] });
  expect(() => classifySurface(rows(() => true).slice(1))).toThrow("expected 44");
});

test("0007 rollback: the tool's verdict comes from the reconciliation readback, never from the error alone", () => {
  const all = (present: boolean) => classifySurface(ROLLBACK_SURFACE.map((s) => ({ what: s.what, present, trace: present })));
  const h3: RollbackReadback = { census: all(true), ledger: ROLLBACK_LEDGER_ROWS.map((name) => ({ name, sha256: "x" })),
    marker: [{ generation: "g3", status: "pass" }] };
  const rolled: RollbackReadback = { census: all(false), ledger: [], marker: [{ generation: "g3", status: "pending" }] };
  const partial: RollbackReadback = { ...h3, census: classifySurface(ROLLBACK_SURFACE.map((s, i) => ({ what: s.what, present: i > 0, trace: i > 0 }))) };
  // COMMIT seen and the readback agrees.
  expect(reconcileRollback(h3, rolled)).toEqual({ outcome: "rolled_back", exit: 0 });
  // COMMIT seen but the readback disagrees: unknown, never success.
  expect(reconcileRollback(h3, h3)).toMatchObject({ outcome: "unknown", exit: 4 });
  // A refusal, and the readback equals the one before: nothing changed.
  expect(reconcileRollback(h3, h3, { code: "55000" })).toEqual({ outcome: "refused_unchanged", exit: 3 });
  expect(reconcileRollback(h3, h3, { code: "2BP01" })).toEqual({ outcome: "refused_unchanged", exit: 3 });
  // Nothing changed, but the surface was ALREADY partial (or absent) before: a distinct stop, never "H3 intact".
  expect(reconcileRollback(partial, partial, { code: "55000" })).toMatchObject({ outcome: "refused_not_h3", exit: 5, reason: expect.stringContaining("already partial") });
  expect(reconcileRollback(rolled, rolled, { code: "55P03" })).toMatchObject({ outcome: "refused_not_h3", exit: 5 });
  // A lost connection after COMMIT: the readback shows the committed rollback.
  expect(reconcileRollback(h3, rolled, {})).toMatchObject({ outcome: "rolled_back", exit: 0, note: expect.stringContaining("committed") });
  // A lost connection with any other state, or a changed marker: unknown.
  expect(reconcileRollback(h3, partial, {})).toMatchObject({ outcome: "unknown", exit: 4 });
  expect(reconcileRollback(h3, { ...h3, marker: [{ generation: "g3", status: "pending" }] }, { code: "57P01" })).toMatchObject({ outcome: "unknown", exit: 4 });
  // The classified no-op only when the readback is absent and unchanged.
  expect(reconcileRollback(rolled, rolled, { code: ALREADY_ROLLED_BACK_SQLSTATE })).toEqual({ outcome: "already_rolled_back", exit: 0 });
  expect(reconcileRollback(partial, partial, { code: ALREADY_ROLLED_BACK_SQLSTATE })).toMatchObject({ outcome: "unknown", exit: 4 });
});

test("0007 rollback: the rollback backend identity must be verified on its own connection", () => {
  const tag = "hoopdb-0007-rollback:abc";
  expect(verifiedIdentity([{ pid: 41, backend_start: "2026-12-09 02:00:00+00", application_name: tag }], tag))
    .toEqual({ pid: 41, backend_start: "2026-12-09 02:00:00+00", application_name: tag });
  // A connection-string application_name that overrode the tag, no row, two rows, no start time: never verified.
  expect(() => verifiedIdentity([{ pid: 41, backend_start: "t", application_name: "from-url" }], tag)).toThrow("not verified");
  expect(() => verifiedIdentity([], tag)).toThrow("0 rows");
  expect(() => verifiedIdentity([{ pid: 1, backend_start: "t", application_name: tag }, { pid: 2, backend_start: "t", application_name: tag }], tag)).toThrow("2 rows");
  expect(() => verifiedIdentity([{ pid: 41, backend_start: null, application_name: tag }], tag)).toThrow("not verified");
});

test("0007 rollback: the settled readback waits for the rollback backend, then locks, then reads ONE snapshot", async () => {
  const all = ROLLBACK_SURFACE.map((x) => ({ what: x.what, present: true, trace: true }));
  const fake = (aliveFor: number) => {
    const calls: string[] = [];
    let polls = 0;
    const query = async (sql: string, params?: unknown[]) => {
      if (sql.includes("pg_stat_activity")) {
        calls.push(`alive?${String(params?.[0])}@${String(params?.[1])}`);
        return { rows: [{ n: polls++ < aliveFor ? 1 : 0 }] };
      }
      calls.push(sql.startsWith("SELECT o.what") ? "census" : sql.includes("__96bulls_migrations") ? "ledger"
        : sql.includes("__96bulls_role_validation") ? "marker" : sql);
      if (sql.startsWith("SELECT o.what")) return { rows: all };
      if (sql.includes("__96bulls_migrations")) return { rows: ROLLBACK_LEDGER_ROWS.map((name) => ({ name, sha256: "x" })) };
      if (sql.includes("__96bulls_role_validation")) return { rows: [{ generation: "g3", status: "pass" }] };
      return { rows: [] };
    };
    return { calls, query };
  };
  const slept: number[] = [];
  const sleep = async (ms: number) => { slept.push(ms); };
  // Alive for two polls, then gone: only then the lock, the snapshot, the reads, unlock.
  const a = fake(2);
  const id = { pid: 41, backend_start: "s1", application_name: "tag-1" };
  const state = await settledReadback(a.query, id, { polls: 5, pollMs: 7, sleep });
  expect(state.census.state).toBe("complete");
  expect(slept).toEqual([7, 7]);
  // Settlement is by the verified backend (pid AND backend_start), never by application_name.
  expect(a.calls).toEqual(["alive?41@s1", "alive?41@s1", "alive?41@s1", "SET lock_timeout = '30s'", "SELECT pg_advisory_lock(961996,1)",
    "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", "census", "ledger", "marker", "COMMIT", "SELECT pg_advisory_unlock(961996,1)"]);
  // Never settles: unsettled (the tool reports unknown), and nothing was read or locked.
  const b = fake(99);
  await expect(settledReadback(b.query, { pid: 42, backend_start: "s2", application_name: "tag-2" }, { polls: 3, pollMs: 1, sleep }))
    .rejects.toBeInstanceOf(RollbackUnsettled);
  expect(b.calls).toEqual(["alive?42@s2", "alive?42@s2", "alive?42@s2"]);
  // The starting readback (no rollback backend yet): no settlement poll, straight to the lock and the snapshot.
  const c = fake(0);
  await settledReadback(c.query, undefined, { sleep });
  expect(c.calls[0]).toBe("SET lock_timeout = '30s'");
});
