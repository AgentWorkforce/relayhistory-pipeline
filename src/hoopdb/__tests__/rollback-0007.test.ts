/** The single-transaction builder for the 96bulls 0007 full-H2 rollback (src/hoopdb/rollback-0007.ts): no database. */
import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  ALREADY_ROLLED_BACK_SQLSTATE, classifySurface, combinedRollbackSql, reconcileRollback, rollbackBody, ROLLBACK_0007_FILES,
  BACKEND_IDENTITY_SQL, TXN_STATUS_SQL, IdentityNotEstablished, READBACK_SQL, ROLLBACK_BEGIN, ROLLBACK_LEDGER_ROWS, ROLLBACK_SURFACE,
  rollbackTransactionRest, RollbackUnsettled, runRollbackTransaction, settledReadback, SURFACE_CENSUS_SQL, verifiedIdentity,
  verifiedWitness, WITNESS_ACQUIRE_SQL, witnessParams, type AuthorityWitness, type RollbackReadback,
} from "../rollback-0007.ts";

const ROOT = join(import.meta.dir, "../../..");
/** A: the rollback's primary. B: another cluster behind the same URL. */
const A = { system_identifier: "7445566778899001122", in_recovery: false, postmaster_start_us: "1796700000000001", database_oid: "16384" };
const B = { system_identifier: "7445566778899009999", in_recovery: false, postmaster_start_us: "1796700000000002", database_oid: "16384" };
/** The lander's fault injection: another cluster with the SAME postmaster start and database oid as A. */
const SAME_TUPLE = { ...A, system_identifier: "7445566778899005555" };
/** A's standby: same system identifier, in recovery (not the writer's authority). */
const STANDBY = { ...A, in_recovery: true };
/** The authority witness W on A (its lock, its backend). */
const W: AuthorityWitness = { k1: 1234567, k2: 7654321, pid: 99, backend_start_us: "1796700000500000", application_name: "hoopdb-0007-witness:w", cluster: A };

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
  expect(SURFACE_CENSUS_SQL).toContain("AS o(ord, what, present, trace) ORDER BY o.ord");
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
    marker: [{ generation: "g3", status: "pass" }], cluster: A };
  const rolled: RollbackReadback = { census: all(false), ledger: [], marker: [{ generation: "g3", status: "pending" }], cluster: A };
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
  // The settled transaction status must agree with the readback.
  expect(reconcileRollback(h3, { ...rolled, txn: "committed" }, {})).toMatchObject({ outcome: "rolled_back", exit: 0 });
  expect(reconcileRollback(h3, { ...h3, txn: "aborted" }, { code: "55000" })).toEqual({ outcome: "refused_unchanged", exit: 3 });
  expect(reconcileRollback(h3, { ...h3, txn: "committed" }, {})).toMatchObject({ outcome: "unknown", exit: 4, reason: expect.stringContaining("COMMITTED") });
  expect(reconcileRollback(h3, { ...h3, txn: "committed" }, { code: "08006" })).toMatchObject({ outcome: "unknown", exit: 4 });
  expect(reconcileRollback(h3, { ...rolled, txn: "aborted" }, {})).toMatchObject({ outcome: "unknown", exit: 4, reason: expect.stringContaining("ABORTED") });
  // Readbacks from different clusters/databases (or an unobservable one): unknown, whatever they show.
  expect(reconcileRollback(h3, { ...h3, cluster: B }, { code: "55000" })).toMatchObject({ outcome: "unknown", exit: 4, reason: expect.stringContaining("different clusters") });
  expect(reconcileRollback(h3, { ...h3, cluster: { ...A, system_identifier: "" } }, { code: "55000" })).toMatchObject({ outcome: "unknown", exit: 4 });
  expect(reconcileRollback(h3, { ...h3, cluster: SAME_TUPLE }, { code: "55000" })).toMatchObject({ outcome: "unknown", exit: 4 });
  expect(reconcileRollback(h3, { ...h3, cluster: STANDBY }, { code: "55000" })).toMatchObject({ outcome: "unknown", exit: 4 });
});

test("0007 rollback: the backend identity is verified, exact and TimeZone-independent (epoch microseconds, never text)", () => {
  const tag = "hoopdb-0007-rollback:abc";
  expect(BACKEND_IDENTITY_SQL).toContain("(extract(epoch FROM backend_start) * 1000000)::bigint");
  expect(BACKEND_IDENTITY_SQL).not.toContain("backend_start::text");
  expect(BACKEND_IDENTITY_SQL).toContain("txid_current()::text AS xid"); // the transaction witness, assigned inside it
  expect(TXN_STATUS_SQL).toContain("SELECT pg_catalog.txid_status($1::bigint) AS status, ");
  for (const sql of [BACKEND_IDENTITY_SQL, TXN_STATUS_SQL, READBACK_SQL]) {
    expect(sql).toContain("pg_catalog.pg_control_system()"); // the XID namespace (system identifier)
    expect(sql).toContain("pg_catalog.pg_is_in_recovery()"); // primary authority
  }
  expect(BACKEND_IDENTITY_SQL).toContain("pg_postmaster_start_time()"); // the cluster, in the same statement
  expect(TXN_STATUS_SQL).toContain("pg_postmaster_start_time()");
  expect(READBACK_SQL).toContain("pg_postmaster_start_time()");
  expect(verifiedIdentity([{ pid: 41, backend_start_us: "1796782454123456", application_name: tag, xid: "9001", ...A }], tag))
    .toEqual({ pid: 41, backend_start_us: "1796782454123456", application_name: tag, xid: "9001", cluster: A });
  expect(() => verifiedIdentity([{ pid: 41, backend_start_us: "1", application_name: tag, xid: null, ...A }], tag)).toThrow("not verified");
  expect(() => verifiedIdentity([{ pid: 41, backend_start_us: "1", application_name: tag, xid: "0", ...A }], tag)).toThrow("not verified");
  expect(() => verifiedIdentity([{ pid: 41, backend_start_us: "1", application_name: tag, xid: "9", postmaster_start_us: null, database_oid: "1" }], tag)).toThrow("not verified");
  // The system identifier unavailable, or a standby: never verified.
  expect(() => verifiedIdentity([{ pid: 41, backend_start_us: "1", application_name: tag, xid: "9", ...A, system_identifier: null }], tag)).toThrow("not verified");
  expect(() => verifiedIdentity([{ pid: 41, backend_start_us: "1", application_name: tag, xid: "9", ...STANDBY }], tag)).toThrow("not verified");
  // An overridden tag, no row, two rows, a missing or non-integer start: never verified.
  expect(() => verifiedIdentity([{ pid: 41, backend_start_us: "1", application_name: "from-url" }], tag)).toThrow("not verified");
  expect(() => verifiedIdentity([], tag)).toThrow("0 rows");
  expect(() => verifiedIdentity([{ pid: 1, backend_start_us: "1", application_name: tag }, { pid: 2, backend_start_us: "1", application_name: tag }], tag)).toThrow("2 rows");
  expect(() => verifiedIdentity([{ pid: 41, backend_start_us: null, application_name: tag }], tag)).toThrow("not verified");
  expect(() => verifiedIdentity([{ pid: 41, backend_start_us: "2026-12-09 02:14:14+00", application_name: tag }], tag)).toThrow("not verified");
});


test("0007 rollback: the authority witness is one statement that takes the lock and reports its own backend; every check proves it", () => {
  // Every check carries the full witness predicate: the granted ExclusiveLock on the key, held by W's pid, in this
  // database, AND that pid's backend is W (exact start, tag).
  expect(WITNESS_ACQUIRE_SQL).toContain("pg_catalog.pg_try_advisory_lock($1::int, $2::int) AS locked");
  for (const sql of [READBACK_SQL, BACKEND_IDENTITY_SQL, TXN_STATUS_SQL]) {
    expect(sql).toContain("AS witness_held");
    for (const part of ["wl.locktype = 'advisory'", "wl.mode = 'ExclusiveLock'", "wl.granted", "wl.objsubid = 2", "wl.database =",
      "wa.backend_start", "wa.application_name"]) expect(sql).toContain(part);
  }
  expect(READBACK_SQL).toContain("wl.classid = $1::int::oid"); // $1..$5
  expect(TXN_STATUS_SQL).toContain("wl.classid = $2::int::oid"); // $1 xid, $2..$6
  expect(witnessParams(W)).toEqual([1234567, 7654321, 99, "1796700000500000", "hoopdb-0007-witness:w"]);
  expect(witnessParams(undefined)).toEqual([null, null, null, null, null]);
  const tag = "hoopdb-0007-witness:w";
  const row = { locked: true, pid: 99, backend_start_us: "1796700000500000", application_name: tag, ...A };
  expect(verifiedWitness([row], 1234567, 7654321, tag)).toEqual(W);
  // Not locked (the key already held), another tag, no cluster, a standby, no row: never a witness.
  for (const bad of [{ ...row, locked: false }, { ...row, application_name: "x" }, { ...row, system_identifier: null }, { ...row, ...STANDBY }])
    expect(() => verifiedWitness([bad], 1234567, 7654321, tag)).toThrow("not established");
  expect(() => verifiedWitness([], 1, 2, tag)).toThrow("0 rows");
});

test("0007 rollback: the rollback transaction is opened first and its identity AND the witness verified INSIDE it, before any rollback statement", async () => {
  const rest = rollbackTransactionRest(ROOT);
  expect(rest.split("\n")).not.toContain(ROLLBACK_BEGIN);
  expect(rest.trimEnd().endsWith("COMMIT;")).toBe(true);
  const tag = "hoopdb-0007-rollback:t1";
  const fake = (idRows: unknown[], restFails?: { code: string }) => {
    const calls: string[] = [];
    const query = async (sql: string, params?: unknown[]) => {
      if (sql === BACKEND_IDENTITY_SQL) {
        expect(params).toEqual(witnessParams(W)); // the witness is checked in the identity statement itself
        calls.push("identity");
        return { rows: idRows };
      }
      calls.push(sql === rest ? "rest" : sql);
      if (sql === rest && restFails) throw Object.assign(new Error("refused"), restFails);
      return { rows: [] };
    };
    return { calls, query };
  };
  const good = [{ pid: 7, backend_start_us: "123", application_name: tag, xid: "77", ...A, witness_held: true }];
  const a = fake(good);
  expect(await runRollbackTransaction(a.query, rest, tag, W)).toEqual({ identity: { pid: 7, backend_start_us: "123", application_name: tag, xid: "77", cluster: A } });
  expect(a.calls).toEqual([ROLLBACK_BEGIN, `SET LOCAL application_name = '${tag}'`, "identity", "rest"]);
  // A refusal of the rollback itself is returned with the verified identity, after a ROLLBACK.
  const b = fake(good, { code: "55000" });
  expect(await runRollbackTransaction(b.query, rest, tag, W)).toMatchObject({ identity: { pid: 7 }, error: { code: "55000" } });
  expect(b.calls).toEqual([ROLLBACK_BEGIN, `SET LOCAL application_name = '${tag}'`, "identity", "rest", "ROLLBACK"]);
  const refusedBeforeRest = [ROLLBACK_BEGIN, `SET LOCAL application_name = '${tag}'`, "identity", "ROLLBACK"];
  // Identity not verified (a pooler or URL overrode the tag): ROLLBACK, the rollback SQL never sent.
  const c = fake([{ ...good[0], application_name: "from-url" }]);
  await expect(runRollbackTransaction(c.query, rest, tag, W)).rejects.toBeInstanceOf(IdentityNotEstablished);
  expect(c.calls).toEqual(refusedBeforeRest);
  // A PROMOTED COPY of A (every identity field equal) where W's lock is not held: ROLLBACK, the rollback SQL never sent.
  const copy = fake([{ ...good[0], witness_held: false }]);
  await expect(runRollbackTransaction(copy.query, rest, tag, W)).rejects.toThrow("witness lock is not held");
  expect(copy.calls).toEqual(refusedBeforeRest);
  // Another cluster (even with the witness flag somehow true): ROLLBACK, never sent.
  const d = fake([{ ...good[0], ...B }]);
  await expect(runRollbackTransaction(d.query, rest, tag, W)).rejects.toThrow("not the witness's");
  expect(d.calls).toEqual(refusedBeforeRest);
  await expect(runRollbackTransaction(fake(good).query, rest, "bad'tag", W)).rejects.toBeInstanceOf(IdentityNotEstablished);
  await expect(runRollbackTransaction(fake(good).query, rest, tag, undefined as never)).rejects.toThrow("authority witness is required");
});

test("0007 rollback: settlement follows the rollback TRANSACTION on the WITNESSED authority; then ONE locked, witnessed readback", async () => {
  const census = ROLLBACK_SURFACE.map((x) => ({ what: x.what, present: true, trace: true }));
  // statusAt / readAt: the server answering the status reads / the readback, and whether W's lock is held there.
  type At = { cluster: typeof A; held: boolean };
  const AUTH: At = { cluster: A, held: true };
  const fake = (statuses: (string | null)[], statusAt: At = AUTH, readAt: At = AUTH) => {
    const calls: string[] = [];
    let polls = 0;
    const query = async (sql: string, params?: unknown[]) => {
      if (sql === TXN_STATUS_SQL) {
        expect(params?.slice(1)).toEqual(witnessParams(W));
        calls.push(`status?${String(params?.[0])}`);
        return { rows: [{ status: statuses[Math.min(polls++, statuses.length - 1)], ...statusAt.cluster, witness_held: statusAt.held }] };
      }
      calls.push(sql === READBACK_SQL ? "readback" : sql);
      if (sql === READBACK_SQL) {
        expect(params).toEqual(witnessParams(W));
        return { rows: [{ census, ledger: ROLLBACK_LEDGER_ROWS.map((name) => ({ name, sha256: "x" })),
          marker: JSON.stringify([{ generation: "g3", status: "pass" }]), ...readAt.cluster, witness_held: readAt.held }] };
      }
      return { rows: [] };
    };
    return { calls, query };
  };
  const slept: number[] = [];
  const sleep = async (ms: number) => { slept.push(ms); };
  const id = { pid: 41, backend_start_us: "1796782454123456", application_name: "tag-1", xid: "9001", cluster: A };
  // In progress twice, then COMMITTED (its backend may persist idle behind a pooler: irrelevant).
  const a = fake(["in progress", "in progress", "committed"]);
  const state = await settledReadback(a.query, id, W, { polls: 5, pollMs: 7, sleep });
  expect(state).toMatchObject({ txn: "committed", census: { state: "complete" }, marker: [{ generation: "g3", status: "pass" }], cluster: A, witness_held: true });
  expect(state.ledger).toHaveLength(4);
  expect(slept).toEqual([7, 7]);
  expect(a.calls).toEqual(["status?9001", "status?9001", "status?9001",
    "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY", "SET LOCAL lock_timeout = '30s'", "SELECT pg_advisory_xact_lock(961996,1)", "readback", "COMMIT"]);
  expect((await settledReadback(fake(["aborted"]).query, id, W, { sleep })).txn).toBe("aborted");
  // Still in progress after the wait / not observable: unsettled (unknown); nothing locked or read.
  const b = fake(["in progress"]);
  await expect(settledReadback(b.query, id, W, { polls: 3, pollMs: 1, sleep })).rejects.toBeInstanceOf(RollbackUnsettled);
  expect(b.calls).toEqual(["status?9001", "status?9001", "status?9001"]);
  await expect(settledReadback(fake([null]).query, id, W, { polls: 3, pollMs: 1, sleep })).rejects.toThrow("not observable");
  // PROMOTED COPY (split primary): every identity field equals A, the same numeric XID aborted there, but W's lock is
  // not held on it: never taken as the rollback's status. Unsettled at once, nothing locked or read.
  const copy = fake(["aborted"], { cluster: A, held: false });
  await expect(settledReadback(copy.query, id, W, { sleep })).rejects.toThrow("witness lock is not held");
  expect(copy.calls).toEqual(["status?9001"]);
  // WITNESS LOST OR RECYCLED during reconciliation: the status is A's, but the readback no longer sees W's lock.
  await expect(settledReadback(fake(["committed"], AUTH, { cluster: A, held: false }).query, id, W, { sleep })).rejects.toThrow("witness lock is not held");
  // Other clusters: the same-tuple injection, a standby, another cluster.
  for (const at of [SAME_TUPLE, STANDBY, B]) {
    await expect(settledReadback(fake(["aborted"], { cluster: at, held: true }).query, id, W, { sleep })).rejects.toBeInstanceOf(RollbackUnsettled);
    await expect(settledReadback(fake(["committed"], AUTH, { cluster: at, held: true }).query, id, W, { sleep })).rejects.toBeInstanceOf(RollbackUnsettled);
  }
  // Misuse fails loudly: no witness, a tag string for the identity.
  await expect(settledReadback(fake(["committed"]).query, id, undefined as never, { sleep })).rejects.toThrow("authority witness");
  await expect(settledReadback(fake(["committed"]).query, "hoopdb-0007-rollback:x" as never, W, { sleep })).rejects.toThrow("verified BackendIdentity");
  // The starting readback (no rollback transaction yet): no settlement poll, no txn, but still witnessed.
  const c = fake(["committed"]);
  const start = await settledReadback(c.query, undefined, W, { sleep });
  expect(c.calls[0]).toBe("BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY");
  expect(start.txn).toBeUndefined();
  await expect(settledReadback(fake(["committed"], AUTH, { cluster: A, held: false }).query, undefined, W, { sleep })).rejects.toThrow("witness lock is not held");
});
