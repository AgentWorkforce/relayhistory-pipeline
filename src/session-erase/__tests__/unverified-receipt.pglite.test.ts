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
import { applySupabaseSchema, migrationFiles, REPO_ROOT } from "../../session-ingest/__tests__/pglite-schema.ts";
import { SESSION_BOOTSTRAP_FILES } from "../../hoopdb/session-bootstrap-chain.ts";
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

/**
 * `skip` leaves those supabase migrations and 96bulls steps out (a main install without the cut-1 steps); the test
 * applies them later as the upgrade does.
 */
async function database(opts: { until?: string; skip?: readonly string[] } = {}) {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } }); open.push(db);
  if (opts.skip?.length) {
    await db.exec(readFileSync(join(REPO_ROOT, "supabase/tests/supabase_shim.sql"), "utf8"));
    for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(readFileSync(join(REPO_ROOT, f), "utf8"));
    for (const f of migrationFiles(REPO_ROOT, opts.until ?? null))
      if (!opts.skip.includes(f)) await db.exec(readFileSync(join(REPO_ROOT, "supabase/migrations", f), "utf8"));
  } else await applySupabaseSchema(db, { until: opts.until ?? null });
  await db.exec("GRANT USAGE ON SCHEMA sessions TO search_consumer_runtime,bulls96_read_api");
  for (const f of readdirSync(join(REPO_ROOT, "src/hoopdb/migrations")).sort())
    if (!opts.skip?.includes(f)) await db.exec(readFileSync(join(REPO_ROOT, "src/hoopdb/migrations", f), "utf8"));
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

describe("install mode preexisting (today's behaviour)", () => {
  test("a zero-worker install completes as before, class zero_worker, receipt shape unchanged", async () => {
    const d = await database();
    expect((await d.db.query<{ mode: string }>("SELECT mode FROM sessions.operator_erase_install_mode")).rows[0]!.mode).toBe("preexisting");
    await d.pointer("s-1");
    expect(await d.begin("s-1")).toMatchObject({ status: "in_progress" });
    const { l } = await d.lease();
    await d.finishStages("s-1", l);
    const r = await d.receipt("s-1");
    expect(r).toMatchObject({ status: "completed", verification_class: "zero_worker", bytes_erased: true, legacy_residual: null });
    const rendered = await d.rpc("ingest_operator_erase_receipt", [ORG, WS, SRC, "s-1"]);
    expect(Object.keys(rendered)).not.toContain("verificationClass");
    expect(erasureReceipt(rendered, { orgId: ORG, workspaceId: WS, source: SRC, sessionId: "s-1" }).status).toBe("completed");
  });

  test("DB worker history refuses erase begin before any fence or receipt write (RH013)", async () => {
    for (const seed of [
      "INSERT INTO sessions.session_verdicts(org_id,workspace_id,harness,session_id,machine_id,trace_id,revision,state,rule) VALUES('o','w','h','s','m','" + trace + "',1,'done','r')",
      "INSERT INTO sessions.pipeline_jobs(stage,work_key,trace_id,org_id,workspace_id,message,dlq) VALUES('summary-long','k','" + trace + "','o','w','{}',true)",
    ]) {
      const d = await database();
      await d.db.exec(seed);
      await d.pointer("s-h");
      expect(await code(d.begin("s-h"))).toBe("RH013");
      expect((await d.db.query("SELECT 1 FROM sessions.session_erasure_receipts")).rows).toEqual([]);
      expect((await d.db.query("SELECT 1 FROM sessions.session_erasure_fences")).rows).toEqual([]);
      expect(await code(d.rpc("operator_erase_admission_v1", [true]))).toBe("RH013");
    }
  });

  test("unclaimed fanout jobs (attempts 0, no lease) do not count as worker history", async () => {
    const d = await database();
    for (const stage of ["summary-short", "summary-long", "status-classify"])
      await d.db.query("INSERT INTO sessions.pipeline_jobs(stage,work_key,trace_id,org_id,workspace_id,message) VALUES($1,$2,$3,'o','w','{}')", [stage, stage, trace]);
    expect((await d.db.query<{ h: boolean }>("SELECT sessions.operator_erase_worker_history_v1() h")).rows[0]!.h).toBe(false);
    await d.pointer("s-1");
    expect(await d.begin("s-1")).toMatchObject({ status: "in_progress" });
    expect(await d.rpc("operator_erase_install_mode_v1", [])).toEqual({ mode: "preexisting", eraserRoleArnSha256: null });
    // A started attempt is history.
    await d.db.exec("UPDATE sessions.pipeline_jobs SET attempts=1 WHERE stage='summary-short'");
    expect((await d.db.query<{ h: boolean }>("SELECT sessions.operator_erase_worker_history_v1() h")).rows[0]!.h).toBe(true);
  });

  test("a populated preexisting upgrade keeps completed, in_progress and failed receipts and admission", async () => {
    const d = await database({ until: PREVIOUS });
    for (const s of ["c", "p", "f"]) { await d.pointer(s); await d.begin(s); }
    const { l } = await d.lease();
    await d.finishStages("c", l);
    await d.db.exec("UPDATE sessions.session_erasure_receipts SET status='failed',failure='{\"step\":\"fence\",\"code\":\"RH010\",\"retryable\":true}' WHERE session_id='f'");
    const before = (await d.db.query<any>("SELECT session_id,status,completed_at,bytes_erased FROM sessions.session_erasure_receipts ORDER BY 1")).rows;
    await d.db.exec(readFileSync(join(REPO_ROOT, `supabase/migrations/${MIGRATION}.sql`), "utf8"));
    const after = (await d.db.query<any>("SELECT session_id,status,completed_at,bytes_erased,verification_class FROM sessions.session_erasure_receipts ORDER BY 1")).rows;
    expect(after.map(({ verification_class, ...rest }: any) => rest)).toEqual(before);
    expect(after.every((r: any) => r.verification_class === "zero_worker")).toBe(true);
    // Failed retry and a new erase still work unchanged.
    expect(await d.begin("f")).toMatchObject({ status: "in_progress" });
    await d.pointer("n"); expect(await d.begin("n")).toMatchObject({ status: "in_progress" });
  });
});

describe("install mode worker_transition", () => {
  test("one way: preexisting -> worker_transition, never back", async () => {
    const d = await database();
    expect((await d.transition()).rows[0]!.r).toMatchObject({ mode: "worker_transition", changed: true });
    expect((await d.transition()).rows[0]!.r).toMatchObject({ changed: false });
    expect(await code(d.transition("e".repeat(64)))).toBe("55000");
    expect(await d.rpc("operator_erase_install_mode_v1", [])).toEqual({ mode: "worker_transition", eraserRoleArnSha256: ROLE });
    expect((await d.db.query<any>("SELECT receipts_at_transition FROM sessions.operator_erase_install_mode")).rows[0].receipts_at_transition).toBe(0);
    expect(await code(d.db.query("UPDATE sessions.operator_erase_install_mode SET mode='preexisting',selected_at=NULL,attestation_sha256=NULL"))).toBe("55000");
    expect(await code(d.db.query("DELETE FROM sessions.operator_erase_install_mode"))).toBe("55000");
    expect(await code(d.db.query("SELECT sessions.operator_erase_select_worker_transition_v1(false,$1,$2)", [ATTEST, ROLE]))).toBe("22023");
  });

  test("the transition is selectable with receipts in any status (20261222010000): in_progress and failed become legacy_unverified, completed stays", async () => {
    for (const status of ["in_progress", "completed", "failed"]) {
      const d = await database();
      await d.pointer("x"); await d.begin("x");
      if (status === "completed") { const { l } = await d.lease(); await d.finishStages("x", l); }
      if (status === "failed") await d.db.exec("UPDATE sessions.session_erasure_receipts SET status='failed',failure='{\"step\":\"fence\",\"code\":\"RH010\",\"retryable\":true}'");
      expect((await d.receipt("x")).status).toBe(status);
      const before = await d.receipt("x");
      expect((await d.transition()).rows[0]!.r).toEqual({ mode: "worker_transition", changed: true, receiptsAtTransition: 0,
        reclassifiedAtTransition: status === "completed" ? 0 : 1, completedAtTransition: status === "completed" ? 1 : 0 });
      const after = await d.receipt("x");
      expect(after.status).toBe(status);
      expect(after.verification_class).toBe(status === "completed" ? "zero_worker" : "legacy_unverified");
      if (status === "completed") expect(after).toEqual(before);
      else expect(after.bytes_erased).toBe(false);
      expect((await d.db.query<any>("SELECT receipts_at_transition, reclassified_at_transition, completed_at_transition FROM sessions.operator_erase_install_mode")).rows[0])
        .toEqual({ receipts_at_transition: 0, reclassified_at_transition: status === "completed" ? 0 : 1, completed_at_transition: status === "completed" ? 1 : 0 });
    }
  });

  test("the reclassification is the transition's only: a direct class change stays refused, in either mode", async () => {
    const d = await database();
    await d.pointer("x"); await d.begin("x");
    expect(await code(d.db.query("UPDATE sessions.session_erasure_receipts SET verification_class='legacy_unverified'"))).toBe("55000");
    // The setting alone (outside the transition) cannot reclassify a completed receipt.
    const { l } = await d.lease(); await d.finishStages("x", l);
    expect((await d.receipt("x")).status).toBe("completed");
    await d.db.exec("BEGIN");
    await d.db.exec("SELECT set_config('bulls96.operator_erase_reclassify','on',true)");
    expect(await code(d.db.query("UPDATE sessions.session_erasure_receipts SET verification_class='legacy_unverified'"))).toBe("55000");
    await d.db.exec("ROLLBACK");
    expect((await d.receipt("x")).verification_class).toBe("zero_worker");
  });

  test("a failed legacy_unverified receipt retries with its class unchanged", async () => {
    const d = await database();
    await d.transition();
    await d.pointer("f"); await d.begin("f");
    const { l } = await d.lease();
    await d.rpc("ingest_operator_runtime_step", [ORG, WS, SRC, "f", l, "searchDocuments", "failed_retryable", 0, "erase_step_failed"]);
    expect((await d.receipt("f")).status).toBe("failed");
    expect(await code(d.db.query("UPDATE sessions.session_erasure_receipts SET verification_class='zero_worker' WHERE session_id='f'"))).toBe("55000");
    expect(await d.begin("f")).toMatchObject({ status: "in_progress", verificationClass: "legacy_unverified" });
  });

  test("restored post-transition DB: every byte artifact done through the OLD 050000 functions never completes", async () => {
    const d = await database();
    await d.transition();
    await d.pointer("old");
    // The old owner entry and record_step (no runtime, no lease): the legacy settle derives completion.
    await d.db.query("SELECT sessions.ingest_operator_erase_session($1,$2,$3,$4,$5,'user','operator')", [ORG, WS, SRC, "old", crypto.randomUUID()]);
    await d.db.query("UPDATE sessions.session_index SET deleted_at=now() WHERE session_id='old'");
    for (const name of ARTIFACTS)
      await d.db.query("SELECT sessions.ingest_operator_erase_record_step($1,$2,$3,$4,$5,'done',0,NULL)", [ORG, WS, SRC, "old", name]);
    const r = await d.receipt("old");
    expect(r).toMatchObject({ status: "in_progress", bytes_erased: false, completed_at: null, verification_class: "legacy_unverified" });
    expect(Object.values(r.artifacts as Record<string, { state: string }>).every(a => a.state === "done")).toBe(true);
    expect(await d.events("old")).toContain("completion_withheld");
    expect(await d.events("old")).not.toContain("completed");
  });

  test("worker history does not block a worker-transition install; new receipts are legacy_unverified", async () => {
    const d = await database();
    await d.db.exec("INSERT INTO sessions.pipeline_jobs(stage,work_key,trace_id,org_id,workspace_id,message) VALUES('status-classify','k','" + trace + "','o','w','{}')");
    await d.db.exec("UPDATE sessions.pipeline_jobs SET attempts=2");
    await d.transition();
    await d.pointer("s-1");
    expect(await d.begin("s-1")).toMatchObject({ status: "in_progress", verificationClass: "legacy_unverified" });
    expect(await code(d.rpc("operator_erase_admission_v1", [false]))).toBe("RH013");
    expect(await d.rpc("operator_erase_admission_v1", [true])).toEqual({ mode: "worker_transition" });
  });

  test("all 16 stages done through the normal step path persist and stay in_progress; only the record RPC finishes", async () => {
    const d = await database();
    await d.transition();
    await d.pointer("s-1"); await d.begin("s-1");
    const { l } = await d.lease();
    await d.finishStages("s-1", l);
    const r = await d.receipt("s-1");
    expect(r.status).toBe("in_progress");
    expect(r.bytes_erased).toBe(false);
    expect(r.completed_at).toBeNull();
    expect(Object.values(r.artifacts as Record<string, { state: string }>).every(a => a.state !== "pending")).toBe(true);
    expect(await d.events("s-1")).toContain("completion_withheld");
    expect(await d.events("s-1")).not.toContain("completed");
    // Old-client record_step (owner helper) behaves the same: the artifact persists, completion is withheld.
    await d.db.query("SELECT sessions.ingest_operator_erase_record_step($1,$2,$3,$4,'stagedObjects','not_applicable',0,NULL)", [ORG, WS, SRC, "s-1"]);
    expect((await d.receipt("s-1")).status).toBe("in_progress");
    // A direct UPDATE to completed is neutralized too.
    await d.db.query("UPDATE sessions.session_erasure_receipts SET status='completed',completed_at=now() WHERE session_id='s-1'");
    expect((await d.receipt("s-1")).status).toBe("in_progress");
    // Disabled outcome: refused, nothing recorded.
    expect(await code(d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "s-1", l, false]))).toBe("RH013");
    // Foreign lease: refused.
    expect(await code(d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "s-1", crypto.randomUUID(), true]))).toBe("RH014");
    const done = await d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "s-1", l, true]);
    expect(done).toMatchObject({ status: "erased_unverified", legacyResidual: "unverified", bytesErased: false, completedAt: null,
      verificationClass: "legacy_unverified", sweepExpired: false, failedPasses: 0 });
    const parsed = erasureReceipt(done, { orgId: ORG, workspaceId: WS, source: SRC, sessionId: "s-1" });
    expect(parsed).toMatchObject({ status: "erased_unverified", legacyResidual: "unverified", verificationClass: "legacy_unverified" });
    // Idempotent repeat; repeat DELETE answers unchanged; nothing moves it again.
    expect(await d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "s-1", l, true])).toEqual(done);
    expect(await d.begin("s-1")).toEqual(done);
    // An identical old-client repeat is a no-op; any change is refused.
    const same = (done.artifacts as Record<string, { count: number; state: string }>).summaries!;
    await d.db.query("SELECT sessions.ingest_operator_erase_record_step($1,$2,$3,$4,'summaries',$5,$6,NULL)", [ORG, WS, SRC, "s-1", same.state, same.count]);
    expect(await code(d.db.query("SELECT sessions.ingest_operator_erase_record_step($1,$2,$3,$4,'summaries','done',$5,NULL)", [ORG, WS, SRC, "s-1", same.count + 5]))).toBe("55000");
    expect(await d.rpc("ingest_operator_erase_receipt", [ORG, WS, SRC, "s-1"])).toEqual(done);
    expect(await code(d.db.query("UPDATE sessions.session_erasure_receipts SET status='completed',completed_at=now(),legacy_residual=NULL WHERE session_id='s-1'"))).toBe("55000");
    const sweeps = (await d.db.query<any>("SELECT pass_no, due_at, hard_stop_at, store_ref FROM sessions.session_erasure_sweeps WHERE session_id='s-1' ORDER BY pass_no")).rows;
    expect(sweeps.length).toBe(9);
    expect(sweeps.every((s: any) => +new Date(s.due_at) <= +new Date(s.hard_stop_at) && s.store_ref === STORE)).toBe(true);
  });

  test("partial stays in_progress; a failed stage stays failed and cannot be recorded", async () => {
    const d = await database();
    await d.transition();
    await d.pointer("s-1"); await d.begin("s-1");
    const { l } = await d.lease();
    await d.rpc("ingest_operator_runtime_step", [ORG, WS, SRC, "s-1", l, "transcriptObjects", "done", 1, null]);
    expect(await code(d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "s-1", l, true]))).toBe("55000");
    await d.rpc("ingest_operator_runtime_step", [ORG, WS, SRC, "s-1", l, "searchDocuments", "failed_retryable", 0, "erase_step_failed"]);
    expect((await d.receipt("s-1")).status).toBe("failed");
    expect(await code(d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "s-1", l, true]))).not.toBe("ok");
  });

  test("a first insert racing the transition: before it the receipt is reclassified, after it the receipt is born legacy", async () => {
    const before = await database();
    await before.pointer("before"); await before.begin("before");
    expect((await before.receipt("before")).verification_class).toBe("zero_worker");
    expect((await before.transition()).rows[0]!.r).toMatchObject({ changed: true, reclassifiedAtTransition: 1 });
    expect((await before.receipt("before")).verification_class).toBe("legacy_unverified");
    const d = await database();
    await d.transition();
    await d.pointer("after"); await d.begin("after");
    expect((await d.receipt("after")).verification_class).toBe("legacy_unverified");
    // ON CONFLICT resume: a second begin repeats, class unchanged.
    expect(await d.begin("after")).toMatchObject({ status: "in_progress", verificationClass: "legacy_unverified" });
  });
});

const FAILED = '{"step":"fence","code":"RH010","retryable":true}';
const summaryRow = (session: string) => `INSERT INTO sessions.session_summaries(org_id,workspace_id,harness,session_id,machine_id,kind,trace_id,revision,content_sha256,status)
  VALUES('${ORG}','${WS}','${SRC}','${session}','machine','short','${trace}',1,'${"c".repeat(64)}','empty')`;
const RECLASSIFY = "20261222010000_operator_erase_transition_reclassify.sql";

describe("upgrade of an install with summary-worker history (review MAJOR 2, 20261222010000)", () => {
  /**
   * A main install with owner erase (20261211001000) and the share check, without the cut-1 steps (030000, 0007,
   * 20261222010000), that ran Bob (a session_summaries row) and has receipts in_progress, failed and completed. Then
   * the upgrade applies the missing steps in the migrator's order.
   */
  async function upgraded() {
    const d = await database({ skip: [`${MIGRATION}.sql`, RECLASSIFY, "0007_summary_erase_cutover.sql"] });
    for (const s of ["p", "f", "c"]) { await d.pointer(s); await d.begin(s); }
    // Complete `c` (main: no class trigger, zero-worker semantics); hold the others back meanwhile.
    const c = crypto.randomUUID();
    await d.db.query("UPDATE sessions.session_erasure_runs SET available_at=now()+interval '1 hour' WHERE session_id<>'c'");
    expect((await d.rpc("ingest_operator_runtime_next", [c]))?.sessionId).toBe("c");
    await d.finishStages("c", c);
    await d.db.query("UPDATE sessions.session_erasure_runs SET available_at=now() - interval '1 second', lease_id=NULL, lease_until=NULL");
    await d.db.exec(`UPDATE sessions.session_erasure_receipts SET status='failed',failure='${FAILED}' WHERE session_id='f'`);
    await d.db.exec(summaryRow("other-session"));
    for (const f of [`supabase/migrations/${MIGRATION}.sql`, `supabase/migrations/${RECLASSIFY}`, "src/hoopdb/migrations/0007_summary_erase_cutover.sql"])
      await d.db.exec(readFileSync(join(REPO_ROOT, f), "utf8"));
    return d;
  }

  test("before the transition: new erases refuse (RH013), and the in-flight run never completes as zero_worker", async () => {
    const d = await upgraded();
    expect((await d.receipt("c")).status).toBe("completed");
    expect(await code(d.rpc("operator_erase_admission_v1", [true]))).toBe("RH013");
    await d.pointer("n");
    expect(await code(d.begin("n"))).toBe("RH013");
    expect(await code(d.begin("f"))).toBe("RH013");
    // Even if a worker drove the in-flight run's stages (the runtime refuses before next(); this is the DB backstop),
    // completion is withheld: no verified completion while a summary writer could still write.
    const { l, w } = await d.lease();
    expect(w.sessionId).toBe("p");
    await d.finishStages("p", l);
    expect(await d.receipt("p")).toMatchObject({ status: "in_progress", verification_class: "zero_worker", bytes_erased: false, completed_at: null });
    expect(await d.events("p")).toContain("completion_withheld");
    expect(await d.events("p")).not.toContain("completed");
  });

  test("the transition is selectable; the in-flight run drains to erased_unverified and the failed one retries as legacy_unverified", async () => {
    const d = await upgraded();
    // Before the fix (20261208030000 alone) this refused 55000 because receipts exist.
    expect((await d.transition()).rows[0]!.r).toEqual({ mode: "worker_transition", changed: true, receiptsAtTransition: 0,
      reclassifiedAtTransition: 2, completedAtTransition: 1 });
    expect((await d.receipt("p")).verification_class).toBe("legacy_unverified");
    expect((await d.receipt("f")).verification_class).toBe("legacy_unverified");
    expect(await d.receipt("c")).toMatchObject({ status: "completed", verification_class: "zero_worker" });
    expect(await d.rpc("operator_erase_admission_v1", [true])).toEqual({ mode: "worker_transition" });
    // The in-flight run drains through the worker-transition path.
    const { l, w } = await d.lease();
    expect(w.sessionId).toBe("p");
    await d.finishStages("p", l);
    expect((await d.receipt("p")).status).toBe("in_progress");
    expect(await d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "p", l, true]))
      .toMatchObject({ status: "erased_unverified", legacyResidual: "unverified", verificationClass: "legacy_unverified", bytesErased: false });
    expect((await d.db.query("SELECT 1 FROM sessions.session_erasure_sweeps WHERE session_id='p'")).rows.length).toBe(9);
    // The failed one retries and drains the same way.
    expect(await d.begin("f")).toMatchObject({ status: "in_progress", verificationClass: "legacy_unverified" });
    await d.db.query("UPDATE sessions.session_erasure_runs SET available_at=now() - interval '1 second' WHERE session_id='f'");
    const next = await d.lease();
    expect(next.w.sessionId).toBe("f");
    await d.finishStages("f", next.l);
    expect(await d.rpc("ingest_operator_runtime_record_unverified", [ORG, WS, SRC, "f", next.l, true])).toMatchObject({ status: "erased_unverified" });
    // New erases begin as legacy_unverified.
    await d.pointer("n");
    expect(await d.begin("n")).toMatchObject({ status: "in_progress", verificationClass: "legacy_unverified" });
  });

  test("the transition's down refuses once a transition was selected under it; without one it restores 20261208030000", async () => {
    const down = readFileSync(join(REPO_ROOT, `supabase/rollbacks/${RECLASSIFY.replace(".sql", ".down.sql")}`), "utf8");
    const sha = createHash("sha256").update(readFileSync(join(REPO_ROOT, `supabase/migrations/${RECLASSIFY}`), "utf8")).digest("hex");
    const ledger = async (d: Db) => {
      await d.db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text NOT NULL)");
      await d.db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2) ON CONFLICT (name) DO UPDATE SET sha256=excluded.sha256",
        [`upstream:${RECLASSIFY}`, sha]);
    };
    const selected = await upgraded();
    await selected.transition();
    await ledger(selected);
    expect(await code(selected.db.exec(down))).toBe("55000");
    await selected.db.exec("ROLLBACK").catch(() => {});
    const none = await upgraded();
    await ledger(none);
    await none.db.exec(down);
    // 20261208030000's transition again: refused with receipts present.
    expect(await code(none.transition())).toBe("55000");
  });
});

describe("sweep", () => {
  test("claims one pass per org, honours leases, and refuses a stale or foreign settle", async () => {
    const d = await database();
    await d.transition();
    await unverified(d, "s-1"); await unverified(d, "s-2");
    expect(await d.rpc("ingest_operator_sweep_claim", [crypto.randomUUID(), STORE, null])).toBeNull();
    await travel(d, "s-1", HOUR + 1000); await travel(d, "s-2", HOUR + 1000);
    const a = crypto.randomUUID();
    const w = await d.rpc("ingest_operator_sweep_claim", [a, STORE, null]);
    expect(w).toMatchObject({ orgId: ORG, passNo: 1, attempt: 1, leaseToken: a, sessionIds: [expect.any(String)] });
    // Same org: the other receipt's due pass waits for the live lease.
    expect(await d.rpc("ingest_operator_sweep_claim", [crypto.randomUUID(), STORE, null])).toBeNull();
    // Another store never sees it.
    expect(await d.rpc("ingest_operator_sweep_claim", [crypto.randomUUID(), "c".repeat(64), null])).toBeNull();
    expect(await code(d.rpc("ingest_operator_sweep_settle", [ORG, WS, SRC, w.sessionId, 1, crypto.randomUUID(), "done", 0, null]))).toBe("RH014");
    const r = await d.rpc("ingest_operator_sweep_settle", [ORG, WS, SRC, w.sessionId, 1, a, "done", 0, null]);
    expect(r.status).toBe("erased_unverified");
    expect(await code(d.rpc("ingest_operator_sweep_settle", [ORG, WS, SRC, w.sessionId, 1, a, "done", 0, null]))).toBe("RH014");
  });

  test("a late find moves only the next pass to now + 1h, at most 3 times, never past the hard stop", async () => {
    const d = await database();
    await d.transition();
    await unverified(d, "s-1");
    let elapsed = 0;
    for (let pass = 1; pass <= 5; pass++) {
      const due = (await d.db.query<{ due_at: Date }>("SELECT due_at FROM sessions.session_erasure_sweeps WHERE session_id='s-1' AND pass_no=$1", [pass])).rows[0]!.due_at;
      const shift = Math.max(0, +due - Date.now()) + 1000; elapsed += shift;
      await travel(d, "s-1", shift);
      const t = crypto.randomUUID();
      const w = await d.rpc("ingest_operator_sweep_claim", [t, STORE, null]);
      expect(w.passNo).toBe(pass);
      await d.rpc("ingest_operator_sweep_settle", [ORG, WS, SRC, "s-1", pass, t, "done", 2, null]);
    }
    const rows = (await d.db.query<any>("SELECT pass_no, accelerated, due_at, hard_stop_at FROM sessions.session_erasure_sweeps WHERE session_id='s-1' ORDER BY pass_no")).rows;
    expect(rows.filter((x: any) => x.accelerated).length).toBe(3);
    expect(rows.every((x: any) => +x.due_at <= +x.hard_stop_at)).toBe(true);
    expect(await d.events("s-1")).toContain("sweep_late_object");
    expect((await d.receipt("s-1")).status).toBe("erased_unverified");
  });

  test("exactly 5 attempts per pass (1m, 5m, 30m, 2h), crash recovery counts, then pass_failed and the next proceeds", async () => {
    const d = await database();
    await d.transition();
    await unverified(d, "s-1");
    await travel(d, "s-1", HOUR + 1000);
    const delays = [60_000, 300_000, 1_800_000, 7_200_000];
    for (let attempt = 1; attempt <= 5; attempt++) {
      const t = crypto.randomUUID();
      const w = await d.rpc("ingest_operator_sweep_claim", [t, STORE, null]);
      expect(w).toMatchObject({ passNo: 1, attempt });
      if (attempt === 3) { await travel(d, "s-1", 16 * 60_000); continue; } // crash: the lease lapses; the attempt counts
      await d.rpc("ingest_operator_sweep_settle", [ORG, WS, SRC, "s-1", 1, t, "failed", null, "store_unavailable"]);
      if (attempt < 5) {
        const next = (await d.db.query<{ n: Date }>("SELECT next_attempt_at n FROM sessions.session_erasure_sweeps WHERE session_id='s-1' AND pass_no=1")).rows[0]!.n;
        expect(Math.round((+next - Date.now()) / 60_000)).toBe(Math.round(delays[attempt - 1]! / 60_000));
        expect(await d.rpc("ingest_operator_sweep_claim", [crypto.randomUUID(), STORE, null])).toBeNull();
        await travel(d, "s-1", delays[attempt - 1]! + 1000);
      }
    }
    const p1 = (await d.db.query<any>("SELECT attempts, failed_at FROM sessions.session_erasure_sweeps WHERE session_id='s-1' AND pass_no=1")).rows[0];
    expect(p1.attempts).toBe(5); expect(p1.failed_at).not.toBeNull();
    expect((await d.rpc("ingest_operator_erase_receipt", [ORG, WS, SRC, "s-1"])).failedPasses).toBe(1);
    await travel(d, "s-1", 6 * HOUR);
    expect((await d.rpc("ingest_operator_sweep_claim", [crypto.randomUUID(), STORE, null])).passNo).toBe(2);
  });

  test("review R3: the final pass is due 6h before the hard stop and is claimable; its lease never outlives the hard stop; a settle at or after the hard stop is refused", async () => {
    const d = await database();
    await d.transition();
    await unverified(d, "s-1");
    const p9 = (await d.db.query<any>("SELECT due_at, hard_stop_at FROM sessions.session_erasure_sweeps WHERE session_id='s-1' AND pass_no=9")).rows[0];
    expect(+new Date(p9.hard_stop_at) - +new Date(p9.due_at)).toBe(6 * HOUR);
    // Every earlier pass resolved, so pass 9 is next: move to 1 minute before the hard stop.
    await d.db.exec("ALTER TABLE sessions.session_erasure_sweeps DISABLE TRIGGER session_erasure_sweeps_fixed");
    await d.db.query("UPDATE sessions.session_erasure_sweeps SET done_at=now(), late_objects=0 WHERE session_id='s-1' AND pass_no<9");
    await d.db.exec("ALTER TABLE sessions.session_erasure_sweeps ENABLE TRIGGER session_erasure_sweeps_fixed");
    await travel(d, "s-1", 90 * DAY - 60_000);
    const a = crypto.randomUUID();
    const w = await d.rpc("ingest_operator_sweep_claim", [a, STORE, null]);
    expect(w).toMatchObject({ passNo: 9, leaseToken: a });
    const leased = (await d.db.query<any>("SELECT lease_until, hard_stop_at FROM sessions.session_erasure_sweeps WHERE session_id='s-1' AND pass_no=9")).rows[0];
    expect(+new Date(leased.lease_until)).toBeLessThanOrEqual(+new Date(leased.hard_stop_at));
    // The hard stop passes while the pass is leased: the settle is refused, never recorded as done.
    await travel(d, "s-1", 2 * 60_000);
    await expect(d.rpc("ingest_operator_sweep_settle", [ORG, WS, SRC, "s-1", 9, a, "done", 0, null]))
      .rejects.toMatchObject({ code: "RH014", message: expect.stringContaining("sweep window has closed") });
    expect((await d.db.query<any>("SELECT done_at FROM sessions.session_erasure_sweeps WHERE session_id='s-1' AND pass_no=9")).rows[0].done_at).toBeNull();
    // A settle exactly within the window still works on a fresh receipt (control).
  });

  test("an overdue pass racing the hard stop never runs: the window ends with its counts", async () => {
    const d = await database();
    await d.transition();
    await unverified(d, "s-1");
    await travel(d, "s-1", 90 * DAY + 1000);
    expect(await d.rpc("ingest_operator_sweep_claim", [crypto.randomUUID(), STORE, null])).toBeNull();
    const o = (await d.db.query<any>("SELECT reason, passes_done, passes_failed, passes_unprocessed FROM sessions.session_erasure_sweep_outcomes WHERE session_id='s-1'")).rows[0];
    expect(o).toEqual({ reason: "hard_stop", passes_done: 0, passes_failed: 0, passes_unprocessed: 9 });
    const r = await d.rpc("ingest_operator_erase_receipt", [ORG, WS, SRC, "s-1"]);
    expect(r).toMatchObject({ status: "erased_unverified", sweepExpired: true });
    expect(await code(d.db.query("UPDATE sessions.session_erasure_sweeps SET hard_stop_at=hard_stop_at+interval '1 day' WHERE session_id='s-1'"))).toBe("55000");
  });
});

describe("down migration", () => {
  const down = () => readFileSync(join(REPO_ROOT, `supabase/rollbacks/${MIGRATION}.down.sql`), "utf8");
  const up = () => readFileSync(join(REPO_ROOT, `supabase/migrations/${MIGRATION}.sql`), "utf8");
  async function ledger(d: Db) {
    await d.db.exec(`CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text NOT NULL)`);
    await d.db.query("INSERT INTO sessions.__96bulls_migrations(name,sha256) VALUES($1,$2) ON CONFLICT (name) DO UPDATE SET sha256=excluded.sha256",
      [`upstream:${MIGRATION}.sql`, createHash("sha256").update(up()).digest("hex")]);
  }
  test("refused once the worker transition was selected (populated)", async () => {
    const d = await database();
    await d.transition();
    await ledger(d);
    expect(await code(d.db.exec(down()))).toBe("55000");
    await d.db.exec("ROLLBACK").catch(() => {});
    await unverified(d, "zw");
    expect(await code(d.db.exec(down()))).toBe("55000");
    await d.db.exec("ROLLBACK").catch(() => {});
    expect((await d.db.query("SELECT to_regclass('sessions.session_erasure_sweeps') r")).rows[0]).toEqual({ r: "sessions.session_erasure_sweeps" });
  });
  test("allowed with zero transition state, and reapply works with completed zero_worker receipts kept", async () => {
    const d = await database();
    await d.pointer("s-1"); await d.begin("s-1");
    const { l } = await d.lease(); await d.finishStages("s-1", l);
    await ledger(d);
    await d.db.exec(down());
    expect((await d.db.query("SELECT to_regclass('sessions.operator_erase_install_mode') r")).rows[0]).toEqual({ r: null });
    expect((await d.receipt("s-1")).status).toBe("completed");
    await d.db.exec(up());
    expect((await d.receipt("s-1")).verification_class).toBe("zero_worker");
    expect((await d.rpc("ingest_operator_erase_receipt", [ORG, WS, SRC, "s-1"])).status).toBe("completed");
  });
});
