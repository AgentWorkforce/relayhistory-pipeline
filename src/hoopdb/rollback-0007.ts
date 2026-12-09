/**
 * The 96bulls 0007 full-H2 rollback as ONE owner transaction (lander HOLD 256137968251351040: no partial state between
 * the destructive steps). The four reviewed files, in order, each with its own guards and RESTRICT drops:
 *   the 0007 operator artifact, then the upstream downs 20261208030000, 20261208012000 and 20261208011000.
 * Each file is a complete transaction on its own (outer `BEGIN ISOLATION LEVEL READ COMMITTED;` ... `COMMIT;`). This module
 * verifies every file's exact bytes (pinned sha256), strips exactly those two outer lines, and wraps the four bodies in a
 * single transaction, so any refusal, lock timeout or late failure (e.g. 2BP01 from an unexpected dependent) rolls back
 * all four, 0007 included. Nothing else in the files changes. A census guard opens the transaction under the migrator
 * lock and classifies the complete named rollback surface first (complete / absent / partial). Used by
 * scripts/hoopdb-0007-rollback.ts, scripts/hoopdb-release-boundary.ts verify, and the tests.
 */
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";

export const ROLLBACK_0007_FILES: readonly { path: string; sha256: string }[] = [
  { path: "supabase/operations/hoopdb_0007_summary_erase_cutover_rollback.sql", sha256: "3a2264bd531a52652bd7e37a5fd4c0b1cd8898321f509b54c3e9bd6c6e7714ea" },
  { path: "supabase/rollbacks/20261208030000_operator_erase_unverified_receipts.down.sql", sha256: "6f397da35c225cef7d7bc1183e82f994d669778b10e3755076e5268dd2361135" },
  { path: "supabase/rollbacks/20261208012000_work_group_evidence_bootstrap_activation.down.sql", sha256: "8dcb7d09bd8fe06a6ce3a6cbccceadddfbb09eb1ecc5cf5bfda9a5da5c4a9df4" },
  { path: "supabase/rollbacks/20261208011000_work_group_evidence_catch_up.down.sql", sha256: "2d7784a51748651bcf14a12a14441233a4fac9df48b46511ab9d510d64562189" },
];

const OUTER_BEGIN = "BEGIN ISOLATION LEVEL READ COMMITTED;";
const OUTER_COMMIT = "COMMIT;";

/** One file's body: its exact bytes verified, exactly one outer BEGIN line and one final COMMIT line removed. */
export function rollbackBody(text: string, path: string, sha256: string): string {
  const got = createHash("sha256").update(text).digest("hex");
  if (got !== sha256) throw new Error(`0007 rollback: ${path} is not the reviewed file (sha256 ${got}, expected ${sha256})`);
  const lines = text.split("\n");
  const begins = lines.flatMap((l, i) => (l === OUTER_BEGIN ? [i] : []));
  const commits = lines.flatMap((l, i) => (l === OUTER_COMMIT ? [i] : []));
  const lastContent = lines.map((l) => l.trim()).reduce((last, l, i) => (l !== "" ? i : last), -1);
  if (begins.length !== 1 || commits.length !== 1 || commits[0] !== lastContent || begins[0]! > commits[0]!)
    throw new Error(`0007 rollback: ${path} does not have exactly one outer transaction to unwrap`);
  return lines.filter((_, i) => i !== begins[0] && i !== commits[0]).join("\n");
}

/**
 * The complete NAMED rollback surface: everything H3 has and H2 does not, i.e. what the four steps remove. The 4 ledger
 * rows; 0007's 7 objects; and every table, function, trigger, constraint and column the three upstream downs DROP (the two
 * CHECK constraints the 030000 down replaces exist in H2 too and are not part of it).
 *
 * Each item has two tests. `present`: exactly the reviewed object (for H3 completeness). `trace`: any remnant of it
 * (for H2 absence). For a trigger, `present` is the exact reviewed, UNQUALIFIED shape: its relation, its function,
 * ENABLED (tgenabled 'O'), its events and level (tgtype), no arguments, no WHEN predicate (tgqual), no UPDATE OF column
 * list (tgattr), not a constraint trigger, no transition tables. `trace` is ANY non-internal trigger of that name on any
 * relation, enabled or not. A disabled, conditional or mis-bound gate is therefore neither complete nor absent: partial.
 * Used by the rollback transaction's census (under the migrator lock), the tool's reconciliation, and
 * `hoopdb-release-boundary.ts verify` in both directions.
 */
type SurfaceItem = { what: string; present: string; trace: string };
const same1 = (what: string, present: string): SurfaceItem => ({ what, present, trace: present });
const fn = (sig: string) => same1(`fn ${sig}`, `to_regprocedure('${sig}') IS NOT NULL`);
const rel = (kind: "table" | "view", name: string) => same1(`${kind} ${name}`, `to_regclass('${name}') IS NOT NULL`);
// pg_trigger.tgtype bits: ROW 1, BEFORE 2, INSERT 4, DELETE 8, UPDATE 16, TRUNCATE 32.
const trg = (name: string, on: string, fnSig: string, tgtype: number): SurfaceItem => ({
  what: `trigger ${name} on ${on}`,
  present: `EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='${name}' AND tgrelid=to_regclass('${on}') AND NOT tgisinternal`
    + ` AND tgenabled='O' AND tgfoid=to_regprocedure('${fnSig}') AND tgtype=${tgtype} AND tgnargs=0`
    + ` AND tgqual IS NULL AND cardinality(tgattr::int2[])=0 AND tgconstraint=0 AND tgoldtable IS NULL AND tgnewtable IS NULL)`,
  trace: `EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='${name}' AND NOT tgisinternal)`,
});
const con = (name: string, on: string) =>
  same1(`constraint ${name} on ${on}`, `EXISTS (SELECT 1 FROM pg_constraint WHERE conname='${name}' AND conrelid=to_regclass('${on}'))`);
const col = (name: string, on: string) =>
  same1(`column ${on}.${name}`, `EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('${on}') AND attname='${name}' AND NOT attisdropped)`);
const GATE = "sessions.summary_erase_statement_gate()";
const BEFORE_IUD_STATEMENT = 2 + 4 + 8 + 16;
export const ROLLBACK_LEDGER_ROWS = [
  "96bulls:0007_summary_erase_cutover.sql",
  "upstream:20261208030000_operator_erase_unverified_receipts.sql",
  "upstream:20261208012000_work_group_evidence_bootstrap_activation.sql",
  "upstream:20261208011000_work_group_evidence_catch_up.sql",
] as const;
export const ROLLBACK_SURFACE: readonly SurfaceItem[] = [
  ...ROLLBACK_LEDGER_ROWS.map((n) => same1(`ledger ${n}`, `EXISTS (SELECT 1 FROM sessions.__96bulls_migrations WHERE name='${n}')`)),
  // 96bulls 0007 (7): both statement gates BEFORE INSERT OR UPDATE OR DELETE FOR EACH STATEMENT on the gate function.
  trg("ingest_erase_fence_summary_lock", "sessions.session_summaries", GATE, BEFORE_IUD_STATEMENT),
  trg("ingest_erase_fence_verdict_lock", "sessions.session_verdicts", GATE, BEFORE_IUD_STATEMENT),
  fn("sessions.summary_erase_statement_gate()"),
  rel("view", "sessions.session_summaries_runtime"),
  fn("sessions.summary_write_fenced_v1(text,text,text,text[])"),
  fn("sessions.summary_publish_v1(jsonb)"),
  fn("sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)"),
  // upstream 20261208030000 down
  trg("session_erasure_receipts_class", "sessions.session_erasure_receipts", "sessions.operator_erase_receipt_class()", 1 + 2 + 4 + 16),
  trg("session_erasure_sweeps_fixed", "sessions.session_erasure_sweeps", "sessions.ingest_operator_sweep_row_guard()", 1 + 2 + 16),
  trg("operator_erase_install_mode_one_way", "sessions.operator_erase_install_mode", "sessions.operator_erase_install_mode_guard()", 1 + 2 + 8 + 16),
  trg("operator_erase_install_mode_no_truncate", "sessions.operator_erase_install_mode", "sessions.ingest_operator_erase_append_only()", 2 + 32),
  fn("sessions.operator_erase_select_worker_transition_v1(boolean,text,text)"),
  fn("sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text)"),
  fn("sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)"),
  fn("sessions.ingest_operator_sweep_claim(uuid,text,text)"),
  fn("sessions.ingest_operator_sweep_end(text,text,text,text,text)"),
  fn("sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean)"),
  fn("sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean)"),
  fn("sessions.operator_erase_record_unverified_core(text,text,text,text,boolean,boolean)"),
  fn("sessions.operator_erase_admission_v1(boolean)"),
  fn("sessions.operator_erase_receipt_class()"),
  fn("sessions.operator_erase_install_mode_v1()"),
  fn("sessions.operator_erase_mode_text()"),
  fn("sessions.operator_erase_worker_history_v1()"),
  fn("sessions.operator_erase_eligible_v1(text,text,text,text)"),
  fn("sessions.ingest_operator_sweep_row_guard()"),
  fn("sessions.operator_erase_install_mode_guard()"),
  rel("table", "sessions.session_erasure_sweep_outcomes"),
  rel("table", "sessions.session_erasure_sweeps"),
  rel("table", "sessions.operator_erase_install_mode"),
  con("session_erasure_receipts_unverified", "sessions.session_erasure_receipts"),
  con("session_erasure_receipts_legacy_bytes", "sessions.session_erasure_receipts"),
  con("session_erasure_receipts_completed_class", "sessions.session_erasure_receipts"),
  col("sweep_hard_stop_at", "sessions.session_erasure_receipts"),
  col("legacy_residual", "sessions.session_erasure_receipts"),
  col("verification_class", "sessions.session_erasure_receipts"),
  // upstream 20261208012000 down
  fn("sessions.work_group_evidence_catch_up_run_v1(integer)"),
  rel("table", "sessions.work_group_evidence_catch_up_health"),
  // upstream 20261208011000 down
  fn("sessions.work_group_evidence_catch_up_v1(integer)"),
  rel("table", "sessions.work_group_evidence_catch_up_cursor"),
];

/** One row per surface item, in ROLLBACK_SURFACE order: (ord int, what text, present boolean, trace boolean). Read-only. */
export const SURFACE_CENSUS_SQL = `SELECT o.ord, o.what, o.present, o.trace FROM (VALUES\n${ROLLBACK_SURFACE
  .map((s, i) => `  (${i}, '${s.what}', ${s.present}, ${s.trace})`).join(",\n")}\n) AS o(ord, what, present, trace) ORDER BY o.ord`;

export type SurfaceState = "complete" | "absent" | "partial";
/** present: exactly reviewed; missing: not exactly reviewed; traces: any remnant (present or not). */
export interface SurfaceCensus { state: SurfaceState; present: string[]; missing: string[]; traces: string[] }
/** complete: every item exactly present (H3); absent: no trace of any item (H2); anything else is partial. */
export function classifySurface(rows: readonly { what: string; present: boolean; trace: boolean }[]): SurfaceCensus {
  if (rows.length !== ROLLBACK_SURFACE.length) throw new Error(`0007 rollback: census returned ${rows.length} rows, expected ${ROLLBACK_SURFACE.length}`);
  const present = rows.filter((r) => r.present === true).map((r) => r.what);
  const missing = rows.filter((r) => r.present !== true).map((r) => r.what);
  const traces = rows.filter((r) => r.trace === true || r.present === true).map((r) => r.what);
  return { state: missing.length === 0 ? "complete" : traces.length === 0 ? "absent" : "partial", present, missing, traces };
}

/** SQLSTATE the census raises when the whole surface is already absent: a classified no-op, never a failure. */
export const ALREADY_ROLLED_BACK_SQLSTATE = "HR000";

/**
 * The census guard that opens the single transaction, under the migrator lock: the complete surface proceeds; a fully
 * absent one raises ALREADY_ROLLED_BACK_SQLSTATE (nothing to do, nothing changed); a partial one refuses (55000) for manual
 * review, so a surviving gate function or a lone trigger is never reported as rolled back.
 */
const CENSUS_GUARD = `SET LOCAL lock_timeout = '5s';
SELECT pg_advisory_xact_lock(961996,1);
DO $census_0007$
DECLARE
  v_n int;
  v_traces int;
  v_total int;
  v_missing text;
BEGIN
  SELECT count(*) FILTER (WHERE s.present), count(*) FILTER (WHERE s.trace OR s.present), count(*),
         string_agg(s.what, ', ') FILTER (WHERE NOT s.present)
    INTO v_n, v_traces, v_total, v_missing
    FROM (${SURFACE_CENSUS_SQL}) AS s;
  IF v_traces = 0 THEN
    RAISE EXCEPTION USING ERRCODE='${ALREADY_ROLLED_BACK_SQLSTATE}', MESSAGE='0007 rollback: already rolled back (no named rollback object or ledger row); nothing to do';
  END IF;
  IF v_n <> v_total THEN
    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE=format('0007 rollback: the named rollback surface is partial (%s of %s exactly present, %s with a trace; missing: %s); manual review', v_n, v_total, v_traces, v_missing);
  END IF;
END
$census_0007$;`;

/** The statement that opens the single owner transaction. */
export const ROLLBACK_BEGIN = OUTER_BEGIN;
/** The transaction's contents after ROLLBACK_BEGIN, through its COMMIT: the census guard, the four verified bodies. */
export function rollbackTransactionRest(root: string): string {
  const bodies = ROLLBACK_0007_FILES.map((f) => `-- ${f.path}\n${rollbackBody(readFileSync(join(root, f.path), "utf8"), f.path, f.sha256)}`);
  return `-- census guard (src/hoopdb/rollback-0007.ts)\n${CENSUS_GUARD}\n${bodies.join("\n")}\n${OUTER_COMMIT}\n`;
}
/** The single owner transaction as one script: ROLLBACK_BEGIN, then rollbackTransactionRest. */
export function combinedRollbackSql(root: string): string {
  return `${OUTER_BEGIN}\n${rollbackTransactionRest(root)}`;
}

/**
 * The authoritative XID namespace and database a statement ran on, read in the SAME statement as the check it guards:
 *  - system_identifier (pg_control_system()): the cluster's identity, fixed at initdb; XIDs are only meaningful within
 *    it (two clusters never share it, whatever their start times or database oids);
 *  - in_recovery (pg_is_in_recovery()): must be false: the writer's authority is the PRIMARY (a standby shares the
 *    system identifier but not the primary's live transaction state);
 *  - postmaster_start_us: the postmaster's exact start instant (integer epoch microseconds): restart / failover evidence
 *    (a restarted or promoted server differs, so the result stays unknown);
 *  - database_oid.
 * Every transaction-status read and readback must prove it ran where the rollback transaction ran; any mismatch, a
 * standby, or an unavailable value (e.g. pg_control_system() not readable) is unknown, never guessed. All catalog
 * references are schema-qualified (pg_catalog), so no search_path object can stand in for them.
 */
export interface ClusterIdentity { system_identifier: string; in_recovery: boolean | null; postmaster_start_us: string; database_oid: string }
export const CLUSTER_ID_COLUMNS = "(SELECT c.system_identifier FROM pg_catalog.pg_control_system() AS c)::text AS system_identifier, "
  + "pg_catalog.pg_is_in_recovery() AS in_recovery, "
  + "(extract(epoch FROM pg_catalog.pg_postmaster_start_time()) * 1000000)::bigint::text AS postmaster_start_us, "
  + "(SELECT d.oid FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database())::text AS database_oid";
const clusterOf = (r: any): ClusterIdentity => ({
  system_identifier: String(r?.system_identifier ?? ""),
  in_recovery: r?.in_recovery === true ? true : r?.in_recovery === false ? false : null,
  postmaster_start_us: String(r?.postmaster_start_us ?? ""),
  database_oid: String(r?.database_oid ?? ""),
});
const validCluster = (c: ClusterIdentity) => /^[0-9]+$/.test(c.system_identifier) && c.in_recovery === false
  && /^[0-9]+$/.test(c.postmaster_start_us) && /^[0-9]+$/.test(c.database_oid);
export const sameCluster = (a: ClusterIdentity, b: ClusterIdentity) => validCluster(a) && validCluster(b)
  && a.system_identifier === b.system_identifier && a.postmaster_start_us === b.postmaster_start_us && a.database_oid === b.database_oid;

/** What the database shows after a rollback attempt, read on a FRESH read-only connection. */
export interface RollbackReadback {
  census: SurfaceCensus;
  ledger: readonly { name: string; sha256: string }[]; // the 4 rollback ledger rows that exist
  marker: readonly { generation: string; status: string }[];
  /** The rollback transaction's settled status (txid_status), on the readback after it; absent on the starting one. */
  txn?: "committed" | "aborted";
  /** Where this readback ran (same statement). */
  cluster: ClusterIdentity;
  /** Whether the authority witness lock was held by W on the server that answered (same statement). */
  witness_held?: boolean;
}
export type RollbackOutcome =
  | { outcome: "rolled_back"; exit: 0; note?: string }
  | { outcome: "already_rolled_back"; exit: 0 }
  | { outcome: "refused_unchanged"; exit: 3 }
  | { outcome: "unknown"; exit: 4; reason: string }
  | { outcome: "refused_not_h3"; exit: 5; reason: string };
const same = (a: RollbackReadback, b: RollbackReadback) =>
  JSON.stringify([a.census, a.ledger, a.marker]) === JSON.stringify([b.census, b.ledger, b.marker]);
/**
 * The tool's verdict, from the SETTLED reconciliation readback only (never from the error alone; see settledReadback).
 * `before` is the settled readback taken before the transaction; `error` is the transaction's error (undefined when the
 * client saw COMMIT succeed).
 *   refused_unchanged (3) only when the surface was COMPLETE before and nothing changed: H3 is intact.
 *   refused_not_h3 (5) when nothing changed but the surface was already partial (or absent) before: NOT an intact H3.
 */
export function reconcileRollback(before: RollbackReadback, after: RollbackReadback, error?: { code?: string }): RollbackOutcome {
  if (!sameCluster(before.cluster, after.cluster))
    return { outcome: "unknown", exit: 4, reason: `the readbacks ran on different clusters/databases (${JSON.stringify(before.cluster)} vs ${JSON.stringify(after.cluster)})` };
  const verdict = reconcileState(before, after, error);
  // The settled transaction status must agree: a committed rollback transaction can only be rolled_back; an aborted one
  // can only be a refusal or the no-op. Any disagreement is unknown.
  if (after.txn === "committed" && verdict.outcome !== "rolled_back")
    return { outcome: "unknown", exit: 4, reason: `the rollback transaction COMMITTED but the readback classifies as ${verdict.outcome}` };
  if (after.txn === "aborted" && verdict.outcome === "rolled_back")
    return { outcome: "unknown", exit: 4, reason: "the rollback transaction ABORTED but the readback shows a rollback" };
  return verdict;
}
function reconcileState(before: RollbackReadback, after: RollbackReadback, error?: { code?: string }): RollbackOutcome {
  const pending = after.marker.length === 1 && after.marker[0]!.status === "pending";
  if (!error) {
    if (after.census.state === "absent" && after.ledger.length === 0 && pending) return { outcome: "rolled_back", exit: 0 };
    return { outcome: "unknown", exit: 4, reason: `the client saw COMMIT but the surface is ${after.census.state} with marker ${JSON.stringify(after.marker)}` };
  }
  if (error.code === ALREADY_ROLLED_BACK_SQLSTATE) {
    if (before.census.state === "absent" && same(after, before)) return { outcome: "already_rolled_back", exit: 0 };
    return { outcome: "unknown", exit: 4, reason: `already-rolled-back reported but the surface is ${after.census.state} (before: ${before.census.state})` };
  }
  if (same(after, before)) {
    if (before.census.state === "complete") return { outcome: "refused_unchanged", exit: 3 };
    return { outcome: "refused_not_h3", exit: 5,
      reason: `nothing changed, but the surface was already ${before.census.state} before this run (not an intact H3); manual review` };
  }
  if (before.census.state === "complete" && after.census.state === "absent" && after.ledger.length === 0 && pending)
    return { outcome: "rolled_back", exit: 0, note: `the client saw an error (${error.code ?? "connection"}) but the settled readback shows the rollback committed` };
  return { outcome: "unknown", exit: 4, reason: `after an error (${error.code ?? "connection"}) the surface is ${after.census.state} and differs from before` };
}

type Query = (sql: string, params?: unknown[]) => Promise<{ rows: any[] }>;

/**
 * The AUTHORITY WITNESS: the actual writer, not merely a server with the right lineage. Before anything else the tool
 * opens a dedicated, DIRECT (session-affine, never pooled) witness connection W. In ONE statement W takes a session
 * advisory lock on a fresh random (int4,int4) key and reports its own backend (pid, exact start, a unique
 * application_name) and cluster identity. W holds that lock until the final readback is done. Every later check (the
 * starting readback, the rollback transaction's identity check, every txid_status poll, the final readback) must prove,
 * IN THE SAME STATEMENT, that this exact lock is granted (key, ExclusiveLock, this database) to exactly that W backend
 * (pid, start instant, tag). Locks live in the server's memory: a physically copied or promoted server, a standby or
 * another cluster never holds it, whatever its system identifier, start time or oids. If W is lost (the lock is released)
 * or its backend recycled, the check fails and the outcome is unknown, never guessed.
 */
export interface AuthorityWitness {
  k1: number; k2: number; pid: number; backend_start_us: string; application_name: string; cluster: ClusterIdentity;
}
/** The five witness parameters, in order: key1, key2, W pid, W start (epoch us), W application_name. */
export const witnessParams = (w: AuthorityWitness | undefined): unknown[] =>
  w ? [w.k1, w.k2, w.pid, w.backend_start_us, w.application_name] : [null, null, null, null, null];
/** The granted lock itself (parameters $n..$n+2: key1, key2, W pid). */
export const witnessLockExpr = (n: number) => `EXISTS (SELECT 1 FROM pg_catalog.pg_locks AS wl
    WHERE wl.locktype = 'advisory' AND wl.mode = 'ExclusiveLock' AND wl.granted
      AND wl.classid = $${n}::int::oid AND wl.objid = $${n + 1}::int::oid AND wl.objsubid = 2 AND wl.pid = $${n + 2}::int
      AND wl.database = (SELECT d.oid FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database()))`;
/** The holder is exactly W's backend (parameters $n+2..$n+4: W pid, W start epoch us, W application_name). */
export const witnessBackendExpr = (n: number) => `EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity AS wa
    WHERE wa.pid = $${n + 2}::int AND (extract(epoch FROM wa.backend_start) * 1000000)::bigint = $${n + 3}::bigint
      AND wa.application_name = $${n + 4}::text)`;
/** The full witness predicate, as one boolean column `witness_held` (parameters $n..$n+4). */
export const witnessHeldColumn = (n: number) => `(${witnessLockExpr(n)} AND ${witnessBackendExpr(n)}) AS witness_held`;
/** Run on W after `SET application_name = <W tag>`: takes the lock and reports W, in ONE statement ($1, $2: the key). */
export const WITNESS_ACQUIRE_SQL = `SELECT pg_catalog.pg_try_advisory_lock($1::int, $2::int) AS locked, a.pid,
    (extract(epoch FROM a.backend_start) * 1000000)::bigint::text AS backend_start_us, a.application_name, ${CLUSTER_ID_COLUMNS}
  FROM pg_catalog.pg_stat_activity AS a WHERE a.pid = pg_catalog.pg_backend_pid()`;
/** W's verified identity, or an Error (nothing attempted). */
export function verifiedWitness(rows: readonly any[], k1: number, k2: number, tag: string): AuthorityWitness {
  if (rows.length !== 1) throw new Error(`authority witness: ${rows.length} rows`);
  const r = rows[0]!;
  const w = { k1, k2, pid: Number(r.pid), backend_start_us: String(r.backend_start_us ?? ""), application_name: String(r.application_name ?? ""),
    cluster: clusterOf(r) };
  if (r.locked !== true || !Number.isInteger(w.pid) || w.pid <= 0 || !/^[0-9]+$/.test(w.backend_start_us) || w.application_name !== tag
    || !validCluster(w.cluster) || !Number.isInteger(k1) || !Number.isInteger(k2) || k1 <= 0 || k2 <= 0)
    throw new Error(`authority witness not established: ${JSON.stringify({ locked: r.locked, ...w })}`);
  return w;
}
const validWitness = (w: unknown): w is AuthorityWitness => {
  const x = w as AuthorityWitness | null;
  return typeof x === "object" && x !== null && Number.isInteger(x.k1) && Number.isInteger(x.k2) && Number.isInteger(x.pid)
    && /^[0-9]+$/.test(String(x.backend_start_us)) && typeof x.application_name === "string" && x.application_name !== ""
    && validCluster(x.cluster ?? ({} as ClusterIdentity));
};

/**
 * The whole readback as ONE statement (so one snapshot even under READ COMMITTED): the census, the 4 rollback ledger rows
 * and the marker, each as JSON, the cluster identity and witness_held (parameters $1..$5: witnessParams).
 */
export const READBACK_SQL = `SELECT
  (SELECT json_agg(json_build_object('what', c.what, 'present', c.present, 'trace', c.trace) ORDER BY c.ord)
     FROM (${SURFACE_CENSUS_SQL}) AS c) AS census,
  (SELECT coalesce(json_agg(json_build_object('name', m.name, 'sha256', m.sha256) ORDER BY m.name COLLATE "C"), '[]'::json)
     FROM sessions.__96bulls_migrations AS m
    WHERE m.name IN (${ROLLBACK_LEDGER_ROWS.map((n) => `'${n}'`).join(", ")})) AS ledger,
  (SELECT coalesce(json_agg(json_build_object('generation', v.generation, 'status', v.status) ORDER BY v.generation), '[]'::json)
     FROM sessions.__96bulls_role_validation AS v WHERE v.name = 'session_directory_search_worker') AS marker,
  ${CLUSTER_ID_COLUMNS},
  ${witnessHeldColumn(1)}`;
const json = (v: unknown): any => (typeof v === "string" ? JSON.parse(v) : v);
/** Reads the readback with ONE statement (the caller owns the transaction and the lock; see settledReadback). */
export async function readRollbackState(query: Query, witness?: AuthorityWitness): Promise<RollbackReadback> {
  const row = (await query(READBACK_SQL, witnessParams(witness))).rows[0]!;
  const census = classifySurface((json(row.census) as any[]).map((r) => ({ what: String(r.what), present: r.present === true, trace: r.trace === true })));
  const ledger = (json(row.ledger) as any[]).map((r) => ({ name: String(r.name), sha256: String(r.sha256) }));
  const marker = (json(row.marker) as any[]).map((r) => ({ generation: String(r.generation), status: String(r.status) }));
  return { census, ledger, marker, cluster: clusterOf(row), witness_held: row.witness_held === true };
}

/** The rollback backend is still alive after the wait: its transaction may yet commit or roll back. */
export class RollbackUnsettled extends Error {}

/**
 * The rollback TRANSACTION's identity, verified INSIDE that transaction (so it is the transaction that runs the downs,
 * even behind a transaction pooler). `xid` (txid_current, assigned there) is the settlement witness: its status
 * (txid_status) is "in progress" exactly while that transaction is open and becomes "committed" or "aborted" when it ends,
 * whether or not the server backend persists (a pooler may keep it idle). pid, backend_start_us (exact start as integer
 * epoch microseconds, TimeZone-independent) and the tag are diagnostics, printed on every outcome.
 */
export interface BackendIdentity { pid: number; backend_start_us: string; application_name: string; xid: string; cluster: ClusterIdentity }
/** The transaction id expression, evaluated inside the rollback transaction (assigns its xid). */
export const TXN_ID_EXPR = "pg_catalog.txid_current()::text";
/** The exact, TimeZone-independent start of a backend: integer microseconds since the epoch. */
export const BACKEND_START_US = "(extract(epoch FROM backend_start) * 1000000)::bigint"; // a pg_stat_activity column
/** Run inside the rollback transaction, after `SET LOCAL application_name`: exactly one row, its own backend. */
export const BACKEND_IDENTITY_SQL =
  `SELECT pid, ${BACKEND_START_US}::text AS backend_start_us, application_name, ${TXN_ID_EXPR} AS xid, ${CLUSTER_ID_COLUMNS},
     ${witnessHeldColumn(1)}
     FROM pg_catalog.pg_stat_activity WHERE pid = pg_catalog.pg_backend_pid()`;
/**
 * The settlement witness: the rollback transaction's status. "in progress" while it is open; "committed" / "aborted"
 * once it ended (backend persisting or not); NULL when no longer observable (then the outcome stays unknown).
 */
export const TXN_STATUS_SQL = `SELECT pg_catalog.txid_status($1::bigint) AS status, ${CLUSTER_ID_COLUMNS}, ${witnessHeldColumn(2)}`;
/** The verified identity, or an Error (then the transaction is rolled back and nothing else is sent). */
export function verifiedIdentity(rows: readonly any[], tag: string): BackendIdentity {
  if (rows.length !== 1) throw new Error(`backend identity: ${rows.length} rows for pg_backend_pid()`);
  const r = rows[0]!;
  const id = { pid: Number(r.pid), backend_start_us: String(r.backend_start_us ?? ""), application_name: String(r.application_name ?? ""),
    xid: String(r.xid ?? ""), cluster: clusterOf(r) };
  if (!Number.isInteger(id.pid) || id.pid <= 0 || !/^[0-9]+$/.test(id.backend_start_us) || id.application_name !== tag
    || !/^[1-9][0-9]*$/.test(id.xid) || !validCluster(id.cluster))
    throw new Error(`backend identity not verified: ${JSON.stringify(id)} (expected application_name ${tag})`);
  return id;
}

/** The rollback transaction's identity could not be verified: it was rolled back before any rollback statement. */
export class IdentityNotEstablished extends Error {}
/**
 * The rollback transaction on ONE connection (`query`): ROLLBACK_BEGIN; SET LOCAL application_name = tag; the backend
 * identity verified INSIDE the transaction (so it is the backend that runs the downs, even behind a transaction pooler);
 * only then `rest` (rollbackTransactionRest: the census guard, the four bodies, COMMIT) in the same transaction. Identity
 * not verified: ROLLBACK, IdentityNotEstablished, nothing else sent. A failure of `rest` is returned (never thrown) with
 * the verified identity, for the settled reconciliation.
 */
export async function runRollbackTransaction(query: Query, rest: string, tag: string, witness: AuthorityWitness):
  Promise<{ identity: BackendIdentity; error?: { code?: string; message?: string } }> {
  if (!/^[A-Za-z0-9:_-]{1,63}$/.test(tag)) throw new IdentityNotEstablished(`invalid application_name tag ${JSON.stringify(tag)}`);
  if (!validWitness(witness)) throw new IdentityNotEstablished("runRollbackTransaction: a verified authority witness is required");
  let identity: BackendIdentity;
  try {
    await query(ROLLBACK_BEGIN);
    await query(`SET LOCAL application_name = '${tag}'`);
    const rows = (await query(BACKEND_IDENTITY_SQL, witnessParams(witness))).rows;
    identity = verifiedIdentity(rows, tag);
    // The rollback transaction must run on the authority: W's lock held there (same statement), same cluster.
    if (rows[0]?.witness_held !== true)
      throw new Error("the authority witness lock is not held on the server running the rollback transaction");
    if (!sameCluster(identity.cluster, witness.cluster))
      throw new Error(`the rollback transaction runs on ${JSON.stringify(identity.cluster)}, not the witness's ${JSON.stringify(witness.cluster)}`);
  } catch (e) {
    await query("ROLLBACK").catch(() => {});
    throw new IdentityNotEstablished((e as Error).message);
  }
  try {
    await query(rest);
    return { identity };
  } catch (e) {
    await query("ROLLBACK").catch(() => {});
    return { identity, error: { code: (e as { code?: string }).code, message: (e as Error).message } };
  }
}

/**
 * A SETTLED, coherent readback on a fresh connection (`query`; never the rollback's own connection):
 *  0. every statement below proves the AUTHORITY WITNESS (W's lock, granted to W's backend) on the server answering it;
 *     otherwise RollbackUnsettled (unknown).
 *  1. settlement (when `identity` is given): wait until the rollback TRANSACTION (its verified xid) is no longer "in
 *     progress": "committed" or "aborted", whatever happens to its backend afterwards (a pooler may keep it idle). Still
 *     in progress after `polls` checks, or no longer observable (NULL / anything else): RollbackUnsettled (unknown).
 *     The settled status is returned in `txn` and must agree with the readback (reconcileRollback).
 *  2. ONE transaction (pooler-safe: a transaction is never split across server backends): BEGIN READ ONLY, SET LOCAL
 *     lock_timeout, the migrator lock (pg_advisory_xact_lock(961996,1): waits for any holder), then the whole readback as
 *     ONE statement (READBACK_SQL), whose READ COMMITTED snapshot is taken after the lock is granted; COMMIT.
 */
export async function settledReadback(query: Query, identity: BackendIdentity | undefined, witness: AuthorityWitness,
  opts: { polls?: number; pollMs?: number; sleep?: (ms: number) => Promise<void> } = {}): Promise<RollbackReadback> {
  const { polls = 60, pollMs = 1000, sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms)) } = opts;
  if (!validWitness(witness)) throw new TypeError("settledReadback: the verified authority witness (verifiedWitness) is required");
  if (identity !== undefined && (typeof identity !== "object" || identity === null || !/^[1-9][0-9]*$/.test(String(identity.xid))
      || !validCluster(identity.cluster ?? ({} as ClusterIdentity))))
    throw new TypeError("settledReadback: identity must be the verified BackendIdentity from runRollbackTransaction (xid and cluster)");
  let txn: "committed" | "aborted" | undefined;
  for (let i = 0; identity; i++) {
    const row = (await query(TXN_STATUS_SQL, [identity.xid, ...witnessParams(witness)])).rows[0];
    // The status read must come from the authority (W's lock, same statement) and the rollback's own cluster.
    if (row?.witness_held !== true)
      throw new RollbackUnsettled("the authority witness lock is not held on the server answering the status read (lost, recycled, or another server)");
    if (!sameCluster(clusterOf(row), identity.cluster))
      throw new RollbackUnsettled(`the transaction status was read on ${JSON.stringify(clusterOf(row))}, not the rollback transaction's ${JSON.stringify(identity.cluster)}`);
    const status = row?.status ?? null;
    if (status === "committed" || status === "aborted") { txn = status; break; }
    if (status !== "in progress")
      throw new RollbackUnsettled(`the rollback transaction ${identity.xid} status is not observable (${JSON.stringify(status)}); not settled`);
    if (i + 1 >= polls)
      throw new RollbackUnsettled(`the rollback transaction ${identity.xid} (pid ${identity.pid}) is still in progress; not settled`);
    await sleep(pollMs);
  }
  await query("BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY");
  try {
    await query("SET LOCAL lock_timeout = '30s'");
    await query("SELECT pg_advisory_xact_lock(961996,1)");
    const state = await readRollbackState(query, witness);
    await query("COMMIT");
    if (state.witness_held !== true)
      throw new RollbackUnsettled("the authority witness lock is not held on the server answering the readback (lost, recycled, or another server)");
    if (!sameCluster(state.cluster, witness.cluster))
      throw new RollbackUnsettled(`the readback ran on ${JSON.stringify(state.cluster)}, not the witness's ${JSON.stringify(witness.cluster)}`);
    if (identity && !sameCluster(state.cluster, identity.cluster))
      throw new RollbackUnsettled(`the readback ran on ${JSON.stringify(state.cluster)}, not the rollback transaction's ${JSON.stringify(identity.cluster)}`);
    return txn ? { ...state, txn } : state;
  } catch (e) {
    await query("ROLLBACK").catch(() => {});
    throw e;
  }
}

/**
 * The named surface and the runtime role's summary ACL in one direction (h2: surface ABSENT; h3: surface COMPLETE),
 * including excess grants. Returns violations ([] = ok). The release tree's own role guard (runtimeRoleViolations) is
 * passed in by the caller and its findings are appended.
 */
export async function releaseSurfaceViolations(
  query: Query,
  expect: "h2" | "h3",
  runtimeRole: string,
  roleGuard?: () => Promise<string[]>,
): Promise<string[]> {
  const out: string[] = [];
  const census = classifySurface((await query(SURFACE_CENSUS_SQL)).rows);
  if (expect === "h2" && census.state !== "absent") out.push(`H3 surface present (${census.traces.join(", ")})`);
  if (expect === "h3" && census.state !== "complete") out.push(`H3 surface missing (${census.missing.join(", ")})`);
  const tablePriv = async (rel: string, p: string) => (await query(
    "SELECT CASE WHEN to_regclass($2::text) IS NULL THEN false ELSE has_table_privilege($1::name, $2::text, $3::text) END ok", [runtimeRole, rel, p])).rows[0]!.ok === true;
  const ALL = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"];
  const want = (rel: string, allowed: readonly string[]) => async () => {
    for (const p of ALL) {
      const has = await tablePriv(rel, p);
      if (has !== allowed.includes(p)) out.push(`${runtimeRole} ${has ? "has excess" : "lacks"} ${p} on ${rel}`);
    }
  };
  if (expect === "h2") {
    await want("sessions.session_summaries", ["SELECT", "INSERT", "UPDATE", "DELETE"])();
  } else {
    await want("sessions.session_summaries", [])();
    await want("sessions.session_summaries_runtime", ["SELECT"])();
    for (const f of ["sessions.summary_write_fenced_v1(text,text,text,text[])", "sessions.summary_publish_v1(jsonb)",
      "sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)"]) {
      const ok = (await query("SELECT CASE WHEN to_regprocedure($2::text) IS NULL THEN false ELSE has_function_privilege($1::name, $2::text, 'EXECUTE') END ok", [runtimeRole, f])).rows[0]!.ok === true;
      if (!ok) out.push(`${runtimeRole} lacks EXECUTE on ${f}`);
    }
  }
  if (roleGuard) for (const v of await roleGuard()) out.push(`release role guard: ${v}`);
  return out;
}
