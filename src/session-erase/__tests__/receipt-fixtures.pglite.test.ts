/**
 * Migration 20261208030000 (operator erase with summary/status workers, design rev 7 cut 1): install mode,
 * receipt classes, the neutralized legacy settle, the erased_unverified record RPC and the bounded sweep.
 * Synthetic PGlite data only.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { createHash } from "node:crypto";
import { applySupabaseSchema, REPO_ROOT } from "../../session-ingest/__tests__/pglite-schema.ts";
import { erasureReceipt } from "../receipt.ts";

setDefaultTimeout(120_000);
const open: PGlite[] = [];
afterEach(async () => { await Promise.all(open.splice(0).map(d => d.close())); });

const MIGRATION = "20261208030000_operator_erase_unverified_receipts";
/** The migration just before this one (inclusive cut-off for an upgrade from a populated database). */
const PREVIOUS = "20261208010000_work_group_hosted_evidence.sql";
const ORG = "org-a", WS = "ws-a", SRC = "claude";
const STORE = "a".repeat(64);
const ATTEST = "b".repeat(64);
const ROLE = "d".repeat(64);
const trace = "019a1f3c-8e2b-7c41-9d3a-5b6f0e2a7c18";
const ARTIFACTS = ["transcriptObjects", "stagedObjects", "bufferedBatches", "bufferedRows", "pointerRows", "ledgerRows",
  "directoryRows", "catalogRows", "largeReadJobs", "searchDocuments", "briefDocuments", "summaries", "briefs",
  "replayPublications", "analysisPublications", "historyDerivedObjects"];

async function database(opts: { until?: string } = {}) {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } }); open.push(db);
  await applySupabaseSchema(db, { until: opts.until ?? null });
  await db.exec("GRANT USAGE ON SCHEMA sessions TO search_consumer_runtime,bulls96_read_api");
  for (const f of readdirSync(join(REPO_ROOT, "src/hoopdb/migrations")).sort())
    await db.exec(readFileSync(join(REPO_ROOT, "src/hoopdb/migrations", f), "utf8"));
  const rpc = async (fn: string, params: unknown[]) => {
    await db.exec("SET ROLE bulls96_session_ingest");
    try { return (await db.query<{ r: any }>(`SELECT sessions.${fn}(${params.map((_, i) => `$${i + 1}`).join(",")}) r`, params)).rows[0]?.r; }
    finally { await db.exec("RESET ROLE"); }
  };
  const pointer = (session: string) => db.query(`INSERT INTO sessions.session_index(
    org_id,workspace_id,harness,session_id,machine_id,user_id,created_at,last_activity_at,storage_provider,bucket,manifest_key,content_sha256,raw_format,trace_id)
    VALUES($1,$2,$3,$4,'machine','user',now(),now(),'s3','bucket',$5,decode(repeat('ab',32),'hex'),'jsonl',$6)`,
    [ORG, WS, SRC, session, `96bulls/${ORG}/v1/ws=${WS}/m=machine/h=${SRC}/d=2026/11/11/s=${session}/manifest.json`, trace]);
  const begin = (session: string, request = crypto.randomUUID()) =>
    rpc("ingest_operator_runtime_begin", [ORG, WS, SRC, session, request, "user", "operator", "bucket", "96bulls", STORE]);
  const receipt = async (session: string) =>
    (await db.query<any>("SELECT * FROM sessions.session_erasure_receipts WHERE org_id=$1 AND workspace_id=$2 AND source=$3 AND session_id=$4",
      [ORG, WS, SRC, session])).rows[0];
  const lease = async () => { const l = crypto.randomUUID(); const w = await rpc("ingest_operator_runtime_next", [l]); return { l, w }; };
  /** Every cleanup stage through the worker's normal path: purge, then the remaining not_applicable steps. */
  const finishStages = async (session: string, l: string) => {
    await rpc("ingest_operator_runtime_step", [ORG, WS, SRC, session, l, "transcriptObjects", "done", 1, null]);
    await rpc("ingest_operator_runtime_purge", [ORG, WS, SRC, session, l]);
    for (const name of ["stagedObjects", "bufferedBatches", "bufferedRows", "historyDerivedObjects"])
      await rpc("ingest_operator_runtime_step", [ORG, WS, SRC, session, l, name, "not_applicable", 0, null]);
  };
  const transition = (role = ROLE) => db.query<{ r: any }>("SELECT sessions.operator_erase_select_worker_transition_v1(true,$1,$2) r", [ATTEST, role]);
  const events = async (session: string) => (await db.query<{ kind: string }>(
    "SELECT kind FROM sessions.session_erasure_events WHERE session_id=$1 ORDER BY event_id", [session])).rows.map(r => r.kind);
  return { db, rpc, pointer, begin, receipt, lease, finishStages, transition, events };
}
type Db = Awaited<ReturnType<typeof database>>;
const code = (p: Promise<unknown>) => p.then(() => "ok", (e: { code?: string }) => e.code ?? "error");

/** Moves a sweep's clock: shifts every time of one receipt's sweep rows (and its hard stop) back by `ms`. */
async function travel(d: Db, session: string, ms: number) {
  const iv = `${ms} milliseconds`;
  await d.db.exec("ALTER TABLE sessions.session_erasure_sweeps DISABLE TRIGGER session_erasure_sweeps_fixed");
  await d.db.exec("ALTER TABLE sessions.session_erasure_receipts DISABLE TRIGGER session_erasure_receipts_class");
  await d.db.query(`UPDATE sessions.session_erasure_sweeps SET due_at=due_at-$2::interval, hard_stop_at=hard_stop_at-$2::interval,
    next_attempt_at=next_attempt_at-$2::interval, lease_until=lease_until-$2::interval WHERE session_id=$1`, [session, iv]);
  await d.db.query("UPDATE sessions.session_erasure_receipts SET sweep_hard_stop_at=sweep_hard_stop_at-$2::interval WHERE session_id=$1", [session, iv]);
  await d.db.exec("ALTER TABLE sessions.session_erasure_receipts ENABLE TRIGGER session_erasure_receipts_class");
  await d.db.exec("ALTER TABLE sessions.session_erasure_sweeps ENABLE TRIGGER session_erasure_sweeps_fixed");
}
const HOUR = 3_600_000, DAY = 24 * HOUR;

async function unverified(d: Db, session: string) {
  await d.pointer(session);
  await d.begin(session);
  const { l } = await d.lease();
  await d.finishStages(session, l);
  return { l, r: await d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, session, l, true]) };
}


/**
 * SQL-rendered receipt fixtures for Control and Web (synthetic PGlite data only). Each receipt is the exact JSON the
 * receipt RPC (sessions.ingest_operator_erase_receipt) renders on the pilot pin, checked by the pinned validator, and
 * printed on one line as `RECEIPT_FIXTURE <name> <json>` for extraction.
 */
const emit = (name: string, session: string, value: unknown) => {
  const parsed = erasureReceipt(value, { orgId: ORG, workspaceId: WS, source: SRC, sessionId: session });
  console.log(`RECEIPT_FIXTURE ${name} ${JSON.stringify(value)}`);
  return parsed;
};
const render = (d: Db, session: string) => d.rpc("ingest_operator_erase_receipt", [ORG, WS, SRC, session]);

test("receipt fixtures: zero_worker completed, worker-transition in_progress, failed, erased_unverified", async () => {
  // (D) zero-worker install (preexisting): today's completed shape, no classified fields.
  const z = await database();
  await z.pointer("s-1"); await z.begin("s-1");
  const zl = await z.lease(); await z.finishStages("s-1", zl.l);
  const completed = emit("D_completed_zero_worker", "s-1", await render(z, "s-1"));
  expect(completed.status).toBe("completed");
  expect(completed.verificationClass).toBeUndefined();

  // Worker-transition installs, one fresh database per fixture (one session each: the lease is unambiguous).
  const b = await database(); await b.transition();
  await b.pointer("s-1"); await b.begin("s-1");
  expect(emit("B_in_progress_legacy_unverified", "s-1", await render(b, "s-1")))
    .toMatchObject({ status: "in_progress", verificationClass: "legacy_unverified", legacyResidual: null });

  const c = await database(); await c.transition();
  await c.pointer("s-1"); await c.begin("s-1");
  const cl = await c.lease();
  await c.rpc("ingest_operator_runtime_step", [ORG, WS, SRC, "s-1", cl.l, "transcriptObjects", "failed_retryable", 0, "erase_step_failed"]);
  expect(emit("C_failed_legacy_unverified", "s-1", await render(c, "s-1")))
    .toMatchObject({ status: "failed", verificationClass: "legacy_unverified", legacyResidual: null });

  const a = await database(); await a.transition();
  await a.pointer("s-1"); await a.begin("s-1");
  const al = await a.lease(); await a.finishStages("s-1", al.l);
  await a.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "s-1", al.l, true]);
  expect(emit("A_erased_unverified", "s-1", await render(a, "s-1")))
    .toMatchObject({ status: "erased_unverified", legacyResidual: "unverified", verificationClass: "legacy_unverified", bytesErased: false, completedAt: null });
});
