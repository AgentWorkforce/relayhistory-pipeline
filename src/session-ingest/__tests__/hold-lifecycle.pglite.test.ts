/**
 * hold-lifecycle.ts against the REAL slot 062320 and 062340 functions (PGlite with every migration), through
 * scripts/backlog-hold.ts pgHoldSession (the tool's own transaction shapes), with real uploads through the TS ledger
 * (deliverBatch) as the ingest role. A synthetic two-org wave-1 run, each org with its own outcome:
 *   A: hold-dry -> install -> (FULL dispatched after the install) -> seal+bind -> verified rollback -> admission back.
 *   B: install -> seal+bind -> marker attempt -> rollback REFUSED -> bridge_complete (empty erase set) -> admission back.
 * Measured: admission refused (RH042) from install to release, as downtime per org (installed_at to released_at, plus
 * the refused attempts); uploads accepted again after release; old and new records readable afterwards.
 * Also:
 *   - a lost-response retry of the install (same epoch) and of seal+bind (same binding);
 *   - a seal+bind interrupted at the bind rolls back whole (still `held`) and its retry succeeds;
 *   - an erase arriving during the hold after an empty initial read makes the empty-set release refuse.
 * Single connection: the two-connection orderings are hold-lifecycle.postgres.test.ts.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import { deliverBatch } from "../deliver.ts";
import { sqlLedger } from "../ledger-sql.ts";
import { deliveryAccount, prepareDelivery } from "../vendor/delivery/prepare.ts";
import { batch, record } from "./support.ts";
import { authorityFixture, epoch as controlEpoch, generation, identity } from "./privacy-authority-support.ts";
import { evidenceHash } from "../authority-evidence.ts";
import { epochHash } from "../erasure-window.ts";
import { HOLD_BIND_FUNCTION, holdReceiptSummary, holdRun, type HoldRunDeps, type HoldSqlSession } from "../hold-lifecycle.ts";
import { main as holdMain, pgHoldSession } from "../../../scripts/backlog-hold.ts";
import { readFileSync } from "node:fs";
import { objectKey, type ObjectStore } from "../../shared/vendor.ts";

setDefaultTimeout(240_000);
const open: (() => unknown)[] = [];
afterEach(async () => { for (const c of open.splice(0).reverse()) await c(); });
const SHA = "1".repeat(40), DRY = "801";
const A = "5e5e5e5e-0000-4000-8000-00000000000a", B = "5e5e5e5e-0000-4000-8000-00000000000b";
const FULL_EVIDENCE = "f".repeat(64), MARKER_EVIDENCE = "c".repeat(64), ROLLBACK_EVIDENCE = "d".repeat(64);
const tenant = (orgId: string) => ({ orgId, workspaceId: "ws-a", userId: "user-1" });

async function fixture() {
  const f = await authorityFixture();
  open.push(f.close);
  await f.seal();
  await f.db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
  for (const slot of ["upstream:20261105062320_ingest_org_admission_fences.sql", "upstream:20261105062340_ingest_org_erasure_history.sql"])
    await f.db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [slot]);
  const session = pgHoldSession(f.db as never);
  // SYNTHETIC ONLY: these fixtures inject a fan-out proof so the install path can be exercised. Production has no
  // provider (fan-out stays unproven and every install refuses before _install: see "the production path" below).
  const SYNTHETIC_FANOUT_PROOF = async () => true;
  // SYNTHETIC: the accepted-stage pre-flight passes (the library's own behaviour is the library's tests).
  const SYNTHETIC_PREFLIGHT_PASS = async () => ({ ok: true as const, counts: { acknowledged: 0, drained: 0, undrained: 0 } });
  // Every receipt the REAL producer writes here must pass the validator its consumers use (no false refusal either).
  const run = async (step: HoldRunDeps["step"], over: Partial<HoldRunDeps> = {}, s: HoldSqlSession = session) => {
    const deps: HoldRunDeps = { step, orgs: [A, B], sha: SHA, withSession: (fn) => fn(s), now: () => Date.now(), concurrency: 1, fanoutProof: SYNTHETIC_FANOUT_PROOF,
      preflight: SYNTHETIC_PREFLIGHT_PASS, ...over };
    const out = await holdRun(deps);
    const v = holdReceiptSummary(JSON.parse(JSON.stringify(out)), { step, orgs: deps.orgs as string[], ...(deps.approved ? { approved: deps.approved } : {}) });
    expect([step, (v.summary as { refused?: string }).refused]).toEqual([step, undefined]);
    return out;
  };
  const one = async (sql: string, p: unknown[] = []) => (await f.db.query<Record<string, any>>(sql, p)).rows[0]!;
  const status = async (org: string) => (await one("SELECT sessions.ingest_org_admission_hold_status($1) s", [org])).s as any;
  // Real uploads through the TS ledger as the ingest role; "accepted" or the SQLSTATE behind the refusal.
  let n = 0;
  const upload = async (org: string): Promise<string> => {
    n++;
    const t = tenant(org), id = `b-${org.slice(-1)}-${n}`, rid = `r-${org.slice(-1)}-${n}`;
    const raw = await batch([record({ record_id: rid, revision: 2, session_id: rid + "-s", origin_id: "machine-a" })],
      { batch_id: id, account_id: await deliveryAccount(t), origin_id: "machine-a" });
    const p = await prepareDelivery(t, raw);
    const w = { version: 1, issuer: "relayhistory-cloud", sourceIdentitySha256: identity, controlEpoch, privacyBaselineSha256: "a".repeat(64), tenant: t,
      originId: p.originId, batchId: p.batchId, batchDigest: p.batchDigest, sourceControlVersion: "0", pending: false, pendingControl: null, privacyVersion: "0",
      originalRecordCount: raw.records.length, candidateCount: p.records.length,
      records: p.records.map((r, i) => ({ preparedOrd: i, processingRank: i, candidateDigest: r.digest, recordId: r.record_id, revision: String(r.revision),
        revisionId: r.revision_id, candidateFenced: false, currentFenced: false, current: null })),
      privacy: { complete: true, deletions: [], resets: [] } };
    const d = (await one("SELECT encode(sha256(convert_to($1::jsonb::text,'UTF8')),'hex') AS d", [JSON.stringify(w)])).d;
    const errs: string[] = [];
    const ledger = sqlLedger(async (sql: string, params: unknown) => { try { return await f.run(sql, params as unknown[]); } catch (e) { errs.push(String((e as any).code)); throw e; } },
      { acceptanceMode: "buffered", expectedGeneration: generation });
    try { await deliverBatch({ ...f.deps, ledger, custody: { witness: w, sourceDigest: d } } as never, t, raw); return "accepted"; }
    catch (e) { const c = String((e as any).code ?? ""); return c.startsWith("ledger_sqlstate_") ? c.slice(16) : errs.at(-1) ?? c; }
  };
  const batches = async (org: string) => (await one("SELECT count(*)::int n FROM sessions.ingest_batches WHERE org_id=$1", [org])).n as number;
  const publicationOpen = async (org: string) => {
    await f.db.exec("BEGIN ISOLATION LEVEL READ COMMITTED");
    try { await f.db.query("SELECT sessions.ingest_org_admission_hold_check($1,'publication')", [org]); return true; }
    catch (e) { return (e as any).code; } finally { await f.db.exec("ROLLBACK"); }
  };
  return { f, session, run, status, upload, batches, publicationOpen, one };
}
const by = (s: { per_org: { org_hash: string }[] }) => Object.fromEntries(s.per_org.map((p) => [p.org_hash, p])) as Record<string, any>;
const H = (o: string) => evidenceHash("org", o);

test("synthetic wave 1: two orgs, measured admission downtime, independent outcomes, resumed uploads and publication, old and new records readable", async () => {
  const x = await fixture();
  // Before the hold: both orgs upload.
  expect([await x.upload(A), await x.upload(B)]).toEqual(["accepted", "accepted"]);
  const before = { A: await x.batches(A), B: await x.batches(B) };
  // hold-dry: both ready to install (no hold, nothing pending, no open canonical claim).
  const d = await x.run("dry");
  expect(d.per_org.every((p: any) => p.verdict === "ready" && p.hold === "absent" && p.pending_batches === 0 && p.canonical_committed === 0 &&
    p.seed_captures === 0 && p.fanout === "proven")).toBe(true);
  // Install (and a lost-response retry: the same request id gives the same epoch, one event).
  const approved = d.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: null }));
  const i1 = await x.run("install", { dryRun: DRY, approved });
  const i2 = await x.run("install", { dryRun: DRY, approved });
  expect(i1.complete && i2.complete).toBe(true);
  expect(i2.per_org.map((p: any) => p.epoch_hash)).toEqual(i1.per_org.map((p: any) => p.epoch_hash));
  for (const o of [A, B]) {
    const st = await x.status(o);
    expect(st.hold.state).toBe("held");
    expect(epochHash(st.hold.epoch)).toBe(by(i1)[H(o)].epoch_hash);
    expect((await x.one("SELECT count(*)::int n FROM sessions.ingest_org_admission_hold_events WHERE epoch=$1::uuid AND kind='installed'", [st.hold.epoch])).n).toBe(1);
  }
  // Admission downtime: every upload refused (RH042) while held; nothing written.
  let refused = 0;
  for (const o of [A, B, A]) { const r = await x.upload(o); expect(r).toBe("RH042"); refused++; }
  expect([await x.batches(A), await x.batches(B)]).toEqual([before.A, before.B]);
  // The FULL is dispatched AFTER the install (062340: installed_at < start <= sealed_at).
  await x.f.db.query("SELECT pg_sleep(0.01)");
  const fullStartedMs = Date.now();
  await x.f.db.query("SELECT pg_sleep(0.01)");
  const sealApproved = i1.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: p.epoch_hash }));
  const full = { run: "802", startedMs: fullStartedMs, evidence: FULL_EVIDENCE };
  const s1 = await x.run("seal", { dryRun: "803", approved: sealApproved, full });
  expect(s1.complete).toBe(true);
  const s2 = await x.run("seal", { dryRun: "803", approved: sealApproved, full }); // lost-response retry: same binding, no error
  expect(s2.complete).toBe(true);
  for (const o of [A, B]) {
    const st = await x.status(o);
    expect(st.hold.state).toBe("sealed");
    expect(st.selected_full).toMatchObject({ run: "802", started_ms: fullStartedMs, evidence_sha256: FULL_EVIDENCE });
    expect(await x.publicationOpen(o)).toBe("RH042"); // publication refused while sealed
  }
  // A: verified rollback (no attempt). B: a marker attempt, then a rollback is REFUSED.
  const epochB = (await x.status(B)).hold.epoch;
  await x.f.db.query("SELECT sessions.ingest_org_admission_hold_marker_attempt($1,$2::uuid,$3)", [B, epochB, MARKER_EVIDENCE]);
  const rb = await x.run("rollback", { dryRun: "804", approved: sealApproved, evidence: ROLLBACK_EVIDENCE });
  expect(by(rb)[H(A)]).toMatchObject({ verdict: "rolled_back", hold: "released" });
  expect(by(rb)[H(B)]).toMatchObject({ verdict: "refused", refused: "hold_marker_attempted" });
  expect(rb.complete).toBe(false);
  // The SQL refuses it too, on its own.
  await expect(x.f.db.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'verified_rollback',$3,NULL,0)", [B, epochB, ROLLBACK_EVIDENCE]))
    .rejects.toMatchObject({ code: "55000" });
  // A is open again; B is still held (independent outcomes).
  expect(await x.upload(A)).toBe("accepted");
  expect(await x.publicationOpen(A)).toBe(true);
  expect(await x.upload(B)).toBe("RH042");
  refused++;
  // B: a DIRECT bridge_complete (NULL detail) with an EMPTY erase set, to show resumption after a release. This is not
  // the A' release transaction (sessions-backlog-integration's, with the 15-source proof and the exclusive key) and does
  // not qualify it.
  const stB = await x.status(B);
  expect(stB.erasures).toBe(0);
  await x.f.db.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'bridge_complete',$3,NULL,$4)", [B, epochB, "e".repeat(64), stB.erasures]);
  expect(await x.upload(B)).toBe("accepted");
  expect(await x.publicationOpen(B)).toBe(true);
  // Downtime per org: installed_at to released_at (both from the hold history), plus the refused attempts counted.
  const downtime = async (o: string) => (await x.one(`SELECT floor(extract(epoch FROM released_at - installed_at) * 1000)::bigint ms
    FROM sessions.ingest_org_admission_holds WHERE held_org=$1 AND state='released'`, [o])).ms;
  const msA = Number(await downtime(A)), msB = Number(await downtime(B));
  expect(msA).toBeGreaterThan(0);
  expect(msB).toBeGreaterThan(msA); // B was held through its attempt to the bridge
  expect(refused).toBe(4);
  // Stage intents from before the hold and after the release are both present. NOTE: presence is not a readback; the
  // real reads of old and new events (and search) are PENDING (Pipeline 610982ce82c1), so this does not qualify A'.
  expect(await x.batches(A)).toBe(before.A + 1);
  expect(await x.batches(B)).toBe(before.B + 1);
  // Buffered uploads: each accepted batch left its stage intent (the record before the hold and the one after).
  for (const o of [A, B]) expect((await x.one("SELECT count(*)::int n FROM sessions.ingest_stage_intents WHERE org_id=$1", [o])).n).toBe(2);
});

test("a seal+bind interrupted at the bind rolls back whole (still held); the retry seals and binds", async () => {
  const x = await fixture();
  const d = await x.run("dry", { orgs: [A] });
  const i = await x.run("install", { orgs: [A], dryRun: DRY, approved: d.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: null })) });
  await x.f.db.query("SELECT pg_sleep(0.01)");
  const full = { run: "802", startedMs: Date.now(), evidence: FULL_EVIDENCE };
  await x.f.db.query("SELECT pg_sleep(0.01)");
  const approved = i.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: p.epoch_hash }));
  // A session whose bind statement dies (a lost connection mid-transaction).
  const broken: HoldSqlSession = { ...x.session, tx: (fn) => x.session.tx((q) => fn(async (t, p) => {
    if (t.includes(HOLD_BIND_FUNCTION)) throw Object.assign(new Error("connection lost"), { code: "08006" });
    return q(t, p);
  })) };
  const s1 = await x.run("seal", { orgs: [A], dryRun: "803", approved, full }, broken);
  expect(s1.per_org[0]).toMatchObject({ verdict: "refused", refused: "hold_seal_failed" });
  const st = await x.status(A);
  expect(st.hold.state).toBe("held"); // the seal was rolled back with the bind
  expect(st.selected_full).toBeNull();
  const s2 = await x.run("seal", { orgs: [A], dryRun: "803", approved, full });
  expect(s2.complete).toBe(true);
  expect((await x.status(A)).hold.state).toBe("sealed");
  // A FULL started before the install never seals (the tool refuses early; 062340 would too).
  const x2 = await fixture();
  const early = Date.now() - 60_000;
  const d2 = await x2.run("dry", { orgs: [B] });
  const i2 = await x2.run("install", { orgs: [B], dryRun: DRY, approved: d2.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: null })) });
  const s3 = await x2.run("seal", { orgs: [B], dryRun: "803", approved: i2.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: p.epoch_hash })),
    full: { ...full, startedMs: early } });
  expect(s3.per_org[0]).toMatchObject({ verdict: "refused", refused: "hold_full_order" });
  expect((await x2.status(B)).hold.state).toBe("held");
});

test("an erase arriving during the hold after an empty initial read makes the empty-set release refuse", async () => {
  const x = await fixture();
  const d = await x.run("dry", { orgs: [A] });
  const i = await x.run("install", { orgs: [A], dryRun: DRY, approved: d.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: null })) });
  await x.f.db.query("SELECT pg_sleep(0.01)");
  const full = { run: "802", startedMs: Date.now(), evidence: FULL_EVIDENCE };
  await x.f.db.query("SELECT pg_sleep(0.01)");
  await x.run("seal", { orgs: [A], dryRun: "803", approved: i.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: p.epoch_hash })), full });
  const epoch = (await x.status(A)).hold.epoch;
  await x.f.db.query("SELECT sessions.ingest_org_admission_hold_marker_attempt($1,$2::uuid,$3)", [A, epoch, MARKER_EVIDENCE]);
  const initial = (await x.status(A)).erasures;
  expect(initial).toBe(0); // the initial read: empty
  // A session erase lands during the hold (an erasure source write; 062340 records it in the history).
  await x.f.db.query("INSERT INTO sessions.session_erasure_fences(org_id, workspace_id, source, session_id) VALUES ($1,'ws-a','claude','sess-erased')", [A]);
  expect((await x.status(A)).erasures).toBe(1);
  // A release against the empty initial read refuses: an empty initial set never guarantees release later.
  await expect(x.f.db.query("SELECT sessions.ingest_org_admission_hold_release($1,$2::uuid,'bridge_complete',$3,NULL,$4)", [A, epoch, "e".repeat(64), initial]))
    .rejects.toMatchObject({ code: "55000" });
  expect((await x.status(A)).hold.state).toBe("marker_attempted"); // still held (fail safe)
});

test("canonical history and an active seed capture refuse: hold-dry not ready, and the install rolls back under the key (no hold row)", async () => {
  const x = await fixture();
  await x.f.db.query(`INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,committed_at,publication_state)
    VALUES($1,'ws','o','b-canon','u',$2,$3,'committed',clock_timestamp(),'canonical')`, [A, "d".repeat(64), "rhr_" + "f".repeat(64)]);
  const gen = (await x.one("SELECT generation FROM sessions.__96bulls_role_validation LIMIT 1")).generation;
  await x.f.db.query(`INSERT INTO sessions.ingest_seed_captures(org_id,workspace_id,source,session_id,generation,source_epoch,fingerprint,state)
    VALUES($1,'ws','claude','s1',$2,0,$3,'{}'::jsonb)`, [B, gen, "a".repeat(64)]);
  const d = await x.run("dry");
  expect(by(d)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_canonical_history", canonical_committed: 1 });
  expect(by(d)[H(B)]).toMatchObject({ verdict: "refused", refused: "hold_seed_capture_active", seed_captures: 1 });
  const i = await x.run("install", { dryRun: DRY, approved: [A, B].map((o) => ({ orgHash: H(o), epochHash: null })) });
  expect(by(i)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_canonical_history", hold: "not_read", epoch_hash: null });
  expect(by(i)[H(B)]).toMatchObject({ verdict: "refused", refused: "hold_seed_capture_active" });
  expect((await x.status(A)).hold).toBeNull();
  expect((await x.status(B)).hold).toBeNull();
  // An EXPIRED capture no longer counts (expiry is schema-terminal).
  await x.f.db.query("UPDATE sessions.ingest_seed_captures SET expires_at = clock_timestamp() - interval '1 minute' WHERE org_id = $1", [B]);
  expect(by(await x.run("dry"))[H(B)]).toMatchObject({ verdict: "ready", seed_captures: 0 });
});

test("the production path: no fan-out proof means hold-dry is not ready and the install refuses BEFORE _install", async () => {
  const x = await fixture();
  const d = await x.run("dry", { fanoutProof: undefined });
  expect(d.per_org.every((p: any) => p.verdict === "refused" && p.refused === "hold_fanout_unproven" && p.fanout === "unproven")).toBe(true);
  const i = await x.run("install", { dryRun: DRY, approved: [A, B].map((o) => ({ orgHash: H(o), epochHash: null })), fanoutProof: undefined });
  expect(i.per_org.every((p: any) => p.refused === "hold_fanout_unproven")).toBe(true);
  for (const o of [A, B]) expect((await x.status(o)).hold).toBeNull();
  expect((await x.one("SELECT count(*)::int n FROM sessions.ingest_org_admission_hold_events")).n).toBe(0);
});

test("an install retry after the epoch advanced (sealed, marker_attempted) reports the actual state and refuses", async () => {
  const x = await fixture();
  const d = await x.run("dry");
  const approved = d.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: null }));
  const i = await x.run("install", { dryRun: DRY, approved });
  await x.f.db.query("SELECT pg_sleep(0.01)");
  const full = { run: "802", startedMs: Date.now(), evidence: FULL_EVIDENCE };
  await x.f.db.query("SELECT pg_sleep(0.01)");
  await x.run("seal", { dryRun: "803", approved: i.per_org.map((p: any) => ({ orgHash: p.org_hash, epochHash: p.epoch_hash })), full });
  await x.f.db.query("SELECT sessions.ingest_org_admission_hold_marker_attempt($1,$2::uuid,$3)", [B, (await x.status(B)).hold.epoch, MARKER_EVIDENCE]);
  const retry = await x.run("install", { dryRun: DRY, approved });
  expect(by(retry)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_epoch_advanced", hold: "sealed", epoch_hash: by(i)[H(A)].epoch_hash });
  expect(by(retry)[H(B)]).toMatchObject({ verdict: "refused", refused: "hold_epoch_advanced", hold: "marker_attempted", epoch_hash: by(i)[H(B)].epoch_hash });
  expect(retry.complete).toBe(false);
  expect((await x.status(A)).hold.state).toBe("sealed"); // nothing changed
});

test("an install retry after a lost receipt, then refused (a seed capture landed), still reports the LIVE hold, never 'no hold' (sessions-backlog-integration MAJOR 1)", async () => {
  const x = await fixture();
  const approved = [{ orgHash: H(A), epochHash: null }];
  const i1 = await x.run("install", { orgs: [A], dryRun: DRY, approved });
  expect(by(i1)[H(A)]).toMatchObject({ verdict: "installed", hold: "held" });
  const live = (await x.status(A)).hold;
  // The first install committed; its receipt is lost. Then a capture lands (gap C), so the retry refuses.
  const gen = (await x.one("SELECT generation FROM sessions.__96bulls_role_validation LIMIT 1")).generation;
  await x.f.db.query(`INSERT INTO sessions.ingest_seed_captures(org_id,workspace_id,source,session_id,generation,source_epoch,fingerprint,state)
    VALUES($1,'ws','claude','s1',$2,0,$3,'{}'::jsonb)`, [A, gen, "a".repeat(64)]);
  const i2 = await x.run("install", { orgs: [A], dryRun: DRY, approved });
  expect(by(i2)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_seed_capture_active", hold: "held", epoch_hash: epochHash(live.epoch) });
  expect((await x.status(A)).hold).toMatchObject({ epoch: live.epoch, state: "held" }); // the first hold is still live
  // A first install that refuses (nothing was live) still reports no hold.
  await x.f.db.query(`INSERT INTO sessions.ingest_seed_captures(org_id,workspace_id,source,session_id,generation,source_epoch,fingerprint,state)
    VALUES($1,'ws','claude','s2',$2,0,$3,'{}'::jsonb)`, [B, gen, "b".repeat(64)]);
  const iB = await x.run("install", { orgs: [B], dryRun: DRY, approved: [{ orgHash: H(B), epochHash: null }] });
  expect(by(iB)[H(B)]).toMatchObject({ verdict: "refused", refused: "hold_seed_capture_active", hold: "not_read", epoch_hash: null });
  expect((await x.status(B)).hold).toBeNull();
});

test("a stale dry across release and reinstall: a seal or rollback approved for the OLD epoch refuses hold_epoch_changed; the NEW epoch stays intact (sessions-backlog-integration MAJOR 2)", async () => {
  const x = await fixture();
  // Epoch 1: installed, then a dry records it (the approval a later execute binds), then it is rolled back.
  await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }] });
  const oldDry = by(await x.run("dry", { orgs: [A] }))[H(A)];
  expect(oldDry).toMatchObject({ hold: "held" });
  const e1 = oldDry.epoch_hash as string;
  expect(by(await x.run("rollback", { orgs: [A], dryRun: "804", approved: [{ orgHash: H(A), epochHash: e1 }], evidence: ROLLBACK_EVIDENCE }))[H(A)].verdict).toBe("rolled_back");
  // Epoch 2: a NEW install (another dry, so another request id).
  await x.run("install", { orgs: [A], dryRun: "811", approved: [{ orgHash: H(A), epochHash: null }] });
  const live2 = (await x.status(A)).hold;
  expect(live2.state).toBe("held");
  expect(epochHash(live2.epoch)).not.toBe(e1);
  const events2 = async () => (await x.one("SELECT count(*)::int n FROM sessions.ingest_org_admission_hold_events WHERE epoch=$1::uuid", [live2.epoch])).n;
  expect(await events2()).toBe(1);
  // The stale dry's approval (epoch 1) for a seal and for a rollback: both refuse, before any write.
  const seal = await x.run("seal", { orgs: [A], dryRun: "803", approved: [{ orgHash: H(A), epochHash: e1 }], full: { run: "802", startedMs: Date.now(), evidence: FULL_EVIDENCE } });
  expect(by(seal)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_epoch_changed" });
  const rb = await x.run("rollback", { orgs: [A], dryRun: "805", approved: [{ orgHash: H(A), epochHash: e1 }], evidence: ROLLBACK_EVIDENCE });
  expect(by(rb)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_epoch_changed" });
  // Without the epoch guard the stale rollback would release epoch 2: it is untouched (held, not sealed or released, one event).
  expect((await x.status(A)).hold).toMatchObject({ epoch: live2.epoch, state: "held", sealed_at: null, released_at: null });
  expect(await events2()).toBe(1);
});

test("the fan-out proof is re-evaluated UNDER the key after _install: proven before the fence but not after rolls the install back (062320 owner, gap B)", async () => {
  const x = await fixture();
  type Q = (t: string, p: readonly unknown[]) => Promise<Record<string, unknown>[]>;
  // What the proof sees through q on each call: the org's hold (its state and epoch) and whether THIS org's 062320
  // key (sessions.ingest_org_admission_hold_key, a bigint advisory key: classid = high 32 bits, objid = low 32 bits,
  // objsubid 1) is granted EXCLUSIVE to this backend. Any other advisory lock does not count.
  const keyHeld = async (org: string, q: Q) => Number((await q(`SELECT count(*)::int AS n FROM pg_locks l,
      (SELECT sessions.ingest_org_admission_hold_key($1) AS k) x
      WHERE l.locktype = 'advisory' AND l.pid = pg_backend_pid() AND l.granted AND l.mode = 'ExclusiveLock' AND l.objsubid = 1
        AND l.classid::bigint = ((x.k >> 32) & 4294967295) AND l.objid::bigint = (x.k & 4294967295)`, [org]))[0]!.n);
  const observe = async (org: string, q: Q) => {
    const st = (await q("SELECT sessions.ingest_org_admission_hold_status($1) AS s", [org]))[0]!.s as any;
    const s = typeof st === "string" ? JSON.parse(st) : st;
    // B's key, read on the SAME q in the same call: whether this backend holds the other org's key at that moment.
    return { state: s.hold?.state ?? null, epoch: s.hold?.epoch ?? null, orgKey: await keyHeld(org, q), otherKey: await keyHeld(B, q) };
  };
  // Flip: proven at the pre-check, unproven under the key.
  const seen: Awaited<ReturnType<typeof observe>>[] = [];
  const flips = async (org: string, q: Q) => { seen.push(await observe(org, q)); return seen.length === 1; };
  const i = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], fanoutProof: flips as never });
  expect(seen.length).toBe(2);
  expect(seen[0]).toEqual({ state: null, epoch: null, orgKey: 0, otherKey: 0 }); // pre-check: no hold, this org's key NOT held yet
  expect(seen[1]!.state).toBe("held"); // under the key: this transaction's own (uncommitted) hold, its epoch
  expect(seen[1]!.epoch).toMatch(/^[0-9a-f-]{36}$/u);
  expect(seen[1]!.orgKey).toBe(1); // this org's key, granted EXCLUSIVE to this backend
  expect(seen[1]!.otherKey).toBe(0); // and, at that same moment, not B's
  expect(by(i)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_fanout_unproven", hold: "not_read", epoch_hash: null });
  expect((await x.status(A)).hold).toBeNull(); // rolled back whole: no hold row
  expect((await x.one("SELECT count(*)::int n FROM sessions.ingest_org_admission_hold_events")).n).toBe(0);
  // Proven both times: installed, and the epoch the proof saw under the key is the one committed.
  const seen2: Awaited<ReturnType<typeof observe>>[] = [];
  const ok = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }],
    fanoutProof: (async (org: string, q: Q) => { seen2.push(await observe(org, q)); return true; }) as never });
  expect(by(ok)[H(A)].verdict).toBe("installed");
  expect(seen2.map((o) => o.orgKey)).toEqual([0, 1]);
  expect(seen2[0]!.state).toBeNull();
  expect(seen2[1]).toMatchObject({ state: "held", epoch: (await x.status(A)).hold.epoch, orgKey: 1, otherKey: 0 }); // B's key: not held under A's
});

test("production wiring: the CLI's fan-out proof is design R; without its SQL the dry reports unproven (seal rows stay ready) and the install refuses; with it but no custodian, the install refuses unproven", async () => {
  const { HOLD_FANOUT_PROOF } = await import("../../../scripts/backlog-hold.ts");
  const { fanoutProofR } = await import("../fanout-proof-r.ts");
  expect(HOLD_FANOUT_PROOF).toBe(fanoutProofR);
  const { readFileSync } = await import("node:fs");
  const cli = readFileSync(new URL("../../../scripts/backlog-hold.ts", import.meta.url), "utf8");
  expect(cli).toContain("fanoutProof: HOLD_FANOUT_PROOF"); // the CLI's holdRun takes it
  const x = await fixture();
  // B already held (a synthetic proof installed it), so its dry row must stay seal-ready whatever R says.
  await x.run("install", { orgs: [B], dryRun: DRY, approved: [{ orgHash: H(B), epochHash: null }] });
  // 1. Production today: R's SQL is a proposal (no slot), so sessions.ingest_fanout_r_proven is absent.
  const d = await x.run("dry", { fanoutProof: HOLD_FANOUT_PROOF });
  expect(by(d)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_fanout_unproven", fanout: "unproven", hold: "absent" });
  expect(by(d)[H(B)]).toMatchObject({ verdict: "ready", hold: "held" }); // not a read failure: the seal can still bind this dry
  const i = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], fanoutProof: HOLD_FANOUT_PROOF });
  // The missing function errors inside the install transaction: refused (fail closed), rolled back, nothing written.
  expect(by(i)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_install_failed", hold: "not_read", epoch_hash: null });
  expect((await x.status(A)).hold).toBeNull();
  // 2. R's SQL present, no custodian accepted (production's state once the slot lands): false, so refused unproven.
  const root = new URL("../../../", import.meta.url);
  await x.f.db.exec(readFileSync(new URL("supabase/proposals/fanout-proof-r/fanout-proof-r.up.sql", root), "utf8"));
  const i2 = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], fanoutProof: HOLD_FANOUT_PROOF });
  expect(by(i2)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_fanout_unproven", fanout: "unproven", hold: "not_read", epoch_hash: null });
  expect((await x.status(A)).hold).toBeNull();
  expect(by(await x.run("dry", { fanoutProof: HOLD_FANOUT_PROOF }))[H(A)]).toMatchObject({ refused: "hold_fanout_unproven", fanout: "unproven" });
});

test("canonical history counts canonical ACCEPTANCE only: a published buffered batch (canonical, receipt kind staged) does not refuse; a canonical-acceptance batch still does (062320 owner 487e6c093d76)", async () => {
  const x = await fixture();
  const row = (org: string, id: string, kind: string | null) => x.f.db.query(`INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,committed_at,publication_state,buffer_receipt_kind)
    VALUES($1,'ws','o',$2,'u',$3,$4,'committed',clock_timestamp(),'canonical',$5)`, [org, id, "d".repeat(64), "rhr_" + id.padEnd(64, "0").slice(0, 64).replace(/[^0-9a-f]/g, "0"), kind]);
  await row(A, "b-published-buffered", "staged"); // ingest_publication_claim flipped it to canonical; its receipt kind stays
  await row(B, "b-canonical-acceptance", null);   // a canonical claim's own row
  const d = await x.run("dry");
  expect(by(d)[H(A)]).toMatchObject({ verdict: "ready", canonical_committed: 0 });
  expect(by(d)[H(B)]).toMatchObject({ verdict: "refused", refused: "hold_canonical_history", canonical_committed: 1 });
  const i = await x.run("install", { dryRun: DRY, approved: [A, B].map((o) => ({ orgHash: H(o), epochHash: null })) });
  expect(by(i)[H(A)]).toMatchObject({ verdict: "installed", hold: "held" });
  expect(by(i)[H(B)]).toMatchObject({ verdict: "refused", refused: "hold_canonical_history" });
  expect((await x.status(B)).hold).toBeNull();
});

describe("accepted-stage pre-flight (design section 5c): one library verdict, before _install and the org key, in dry and install", () => {
  const counts = { acknowledged: 2, drained: 1, undrained: 1 };
  const refuse = (code: "preflight_erase_refusal" | "preflight_erase_history_uncovered" | "preflight_evidence_unavailable") =>
    async () => ({ ok: false as const, code, counts: null });
  const events = async (x: Awaited<ReturnType<typeof fixture>>) => (await x.one("SELECT count(*)::int n FROM sessions.ingest_org_admission_hold_events")).n;

  test("a refusal stops the install BEFORE any session, transaction, _install or org key: no hold, no event; every code passes through unchanged", async () => {
    const x = await fixture();
    for (const code of ["preflight_erase_refusal", "preflight_erase_history_uncovered", "preflight_evidence_unavailable"] as const) {
      let sessions = 0;
      const i = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], preflight: refuse(code),
        withSession: (fn) => { sessions++; return fn(x.session); } });
      expect([code, by(i)[H(A)]]).toEqual([code, expect.objectContaining({ verdict: "refused", refused: code, preflight: "refused", hold: "not_read", epoch_hash: null })]);
      expect([code, sessions]).toEqual([code, 0]); // no session was even opened
      expect((await x.status(A)).hold).toBeNull();
      expect(await events(x)).toBe(0);
    }
  });

  test("absent, throwing or malformed pre-flight fails closed: preflight_evidence_unavailable, nothing written", async () => {
    const x = await fixture();
    for (const [name, pf] of [["absent", undefined], ["throws", async () => { throw new Error("boom"); }],
      ["malformed", async () => ({ ok: false, code: "not_a_code", counts: null })], ["null", async () => null]] as const) {
      const i = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], preflight: pf as never });
      expect([name, by(i)[H(A)]]).toEqual([name, expect.objectContaining({ verdict: "refused", refused: "preflight_evidence_unavailable", preflight: "refused" })]);
      expect((await x.status(A)).hold).toBeNull();
    }
    expect(await events(x)).toBe(0);
  });

  test("REGRESSION (review of b67f5371): a malformed SUCCESS refuses before the install session; valid empty and nonempty passes are the controls", async () => {
    const x = await fixture();
    const c = (a: unknown, d: unknown, u: unknown) => ({ acknowledged: a, drained: d, undrained: u });
    const bad: [string, unknown][] = [
      ["no counts", { ok: true }], ["null counts", { ok: true, counts: null }], ["sum mismatch", { ok: true, counts: c(3, 1, 1) }],
      ["sum below", { ok: true, counts: c(1, 1, 1) }], ["negative", { ok: true, counts: c(0, 1, -1) }], ["fraction", { ok: true, counts: c(1.5, 1, 0.5) }],
      ["NaN", { ok: true, counts: c(NaN, NaN, NaN) }], ["unsafe", { ok: true, counts: c(2 ** 53, 2 ** 53, 0) }], ["string count", { ok: true, counts: c("1", "1", "0") }],
      ["extra counts key", { ok: true, counts: { ...c(1, 1, 0), erased: 0 } }], ["missing counts key", { ok: true, counts: { acknowledged: 0, drained: 0 } }],
      ["extra top key", { ok: true, counts: c(0, 0, 0), code: "preflight_erase_refusal" }], ["ok truthy", { ok: 1, counts: c(0, 0, 0) }],
      ["array counts", { ok: true, counts: [0, 0, 0] }], ["refusal, unknown code", { ok: false, code: "hold_fanout_unproven", counts: null }],
      ["refusal, bad counts", { ok: false, code: "preflight_erase_refusal", counts: c(1, 1, 1) }], ["refusal, no counts key", { ok: false, code: "preflight_erase_refusal" }],
    ];
    for (const [name, v] of bad) {
      let sessions = 0;
      const i = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], preflight: (async () => v) as never,
        withSession: (fn) => { sessions++; return fn(x.session); } });
      expect([name, by(i)[H(A)], sessions]).toEqual([name, expect.objectContaining({ verdict: "refused", refused: "preflight_evidence_unavailable", preflight: "refused", hold: "not_read" }), 0]);
    }
    expect((await x.status(A)).hold).toBeNull();
    expect(await events(x)).toBe(0);
    // The controls: a valid empty pass and a valid nonempty pass install; a valid refusal with counts passes its code through.
    const i0 = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], preflight: async () => ({ ok: true as const, counts: c(0, 0, 0) as never }) });
    expect(by(i0)[H(A)]).toMatchObject({ verdict: "installed", preflight: "pass" });
    const iR = await x.run("install", { orgs: [B], dryRun: DRY, approved: [{ orgHash: H(B), epochHash: null }], preflight: async () => ({ ok: false as const, code: "preflight_erase_refusal" as const, counts: c(3, 1, 1) as never }) });
    expect(by(iR)[H(B)]).toMatchObject({ refused: "preflight_erase_refusal", preflight: "refused" });
    const i2 = await x.run("install", { orgs: [B], dryRun: DRY, approved: [{ orgHash: H(B), epochHash: null }], preflight: async () => ({ ok: true as const, counts: c(5, 2, 3) as never }) });
    expect(by(i2)[H(B)]).toMatchObject({ verdict: "installed", preflight: "pass" });
  });

  test("a pass satisfies nothing else: canonical acceptance and an unproven fan-out still refuse under the key; a clean org installs with preflight pass", async () => {
    const x = await fixture();
    const pass = async () => ({ ok: true as const, counts });
    await x.f.db.query(`INSERT INTO sessions.ingest_batches(org_id,workspace_id,origin_id,batch_id,user_id,digest,receipt_id,state,committed_at,publication_state)
      VALUES($1,'ws','o','b-canon','u',$2,$3,'committed',clock_timestamp(),'canonical')`, [A, "d".repeat(64), "rhr_" + "f".repeat(64)]);
    const i1 = await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], preflight: pass });
    expect(by(i1)[H(A)]).toMatchObject({ verdict: "refused", refused: "hold_canonical_history", preflight: "pass" });
    const i2 = await x.run("install", { orgs: [B], dryRun: DRY, approved: [{ orgHash: H(B), epochHash: null }], preflight: pass, fanoutProof: async () => false });
    expect(by(i2)[H(B)]).toMatchObject({ verdict: "refused", refused: "hold_fanout_unproven", preflight: "pass" });
    const i3 = await x.run("install", { orgs: [B], dryRun: DRY, approved: [{ orgHash: H(B), epochHash: null }], preflight: pass });
    expect(by(i3)[H(B)]).toMatchObject({ verdict: "installed", hold: "held", preflight: "pass" });
  });

  test("the dry reports the SAME library verdict for an install-ready org; held orgs are not pre-flighted (their seal and rollback rows stay ready)", async () => {
    const x = await fixture();
    await x.run("install", { orgs: [B], dryRun: DRY, approved: [{ orgHash: H(B), epochHash: null }] }); // B held
    let calls: string[] = [];
    const pf = async (org: string) => { calls.push(org); return { ok: false as const, code: "preflight_erase_refusal" as const, counts }; };
    const d = await x.run("dry", { preflight: pf });
    expect(by(d)[H(A)]).toMatchObject({ verdict: "refused", refused: "preflight_erase_refusal", preflight: "refused", hold: "absent" });
    expect(by(d)[H(B)]).toMatchObject({ verdict: "ready", hold: "held", preflight: "not_run" });
    expect(calls).toEqual([A]);
    // The install takes the same verdict from the same function.
    calls = [];
    expect(by(await x.run("install", { orgs: [A], dryRun: DRY, approved: [{ orgHash: H(A), epochHash: null }], preflight: pf }))[H(A)])
      .toMatchObject({ refused: "preflight_erase_refusal", preflight: "refused" });
    expect(calls).toEqual([A]);
  });
});

/**
 * The REAL entrypoint (scripts/backlog-hold.ts main) with the REAL library pre-flight (accepted-stage-export.ts
 * holdPreflight) and the real fan-out proof R, offline: PGlite stands in for the owner database behind the CLI's
 * client seam, and the fixture's real buffered uploads are the accepted stages (their objects in the fixture's store,
 * the same key root). SYNTHETIC orgs, wave lists and custodian only.
 */
describe("backlog-hold CLI with the real accepted-stage pre-flight (offline)", () => {
  const R_UP = readFileSync("supabase/proposals/fanout-proof-r/fanout-proof-r.up.sql", "utf8");
  const hx = (c: string) => c.repeat(64);
  const SEQ = (o: string) => [H(o), "h_" + "2".repeat(32), "h_" + "3".repeat(32)];
  /** Clients over the one PGlite: a transaction holds the database until its COMMIT/ROLLBACK (no interleaving). */
  function clients(db: { query(t: string, p?: unknown[]): Promise<{ rows: any[] }> }, fault: { showFails?: number } = {}) {
    let owner: object | null = null;
    const waiters: (() => void)[] = [];
    const acquire = async (me: object) => { while (owner !== null && owner !== me) await new Promise<void>((r) => waiters.push(r)); owner = me; };
    const release = () => { owner = null; for (const w of waiters.splice(0)) w(); };
    const made: { ended: boolean; queries: string[] }[] = [];
    const make = () => {
      const me = { ended: false, queries: [] as string[] };
      made.push(me);
      const client = {
        on() { return client; }, async connect() {}, async end() { me.ended = true; },
        async query(text: string, params: unknown[] = []) {
          if (me.ended) throw new Error("client_ended_reused");
          const t = text.trim();
          me.queries.push(t.split(/\s+/).slice(0, 4).join(" "));
          const tx = owner === me;
          await acquire(me);
          try {
            if (t === "SHOW transaction_read_only" && (fault.showFails ?? 0) > 0) { fault.showFails!--; throw new Error("connection reset"); }
            return await db.query(text, params);
          } finally { if (!tx && !/^BEGIN/.test(t) || /^(COMMIT|ROLLBACK)/.test(t)) release(); }
        },
      };
      return client;
    };
    return { make, made };
  }
  const cli = async (x: Awaited<ReturnType<typeof fixture>>, argv: string[], stdin: Record<string, unknown>, o: { store?: ObjectStore; fault?: { showFails?: number } } = {}) => {
    const c = clients(x.f.db as never, o.fault);
    let pf: readonly unknown[] = [];
    const out = await holdMain(argv, { stdin: () => JSON.stringify({ dbUrl: "postgres://offline.invalid/x", ...stdin }), enabledOrgHashes: { marker: SEQ(A), hold: SEQ(A) },
      ownerConfig: (u) => ({ connectionString: u }), pgClient: c.make as never, store: o.store ?? x.f.deps.target.store, onPreflightClients: (l) => { pf = l; } });
    return { ...out, made: c.made, preflightClients: () => pf.length };
  };
  const bucket = ["--bucket", "synthetic-bucket", "--region", "us-east-1"];
  const dryArgv = (orgs: string[]) => ["dry", ...bucket, "--sha", SHA, ...orgs.flatMap((o) => ["--org", o])];
  const installArgv = ["install", ...bucket, "--sha", SHA, "--dry-run", DRY, "--org", A, "--wave-org", H(A)];
  const approvedA = { approved: [{ orgHash: H(A), epochHash: null }] };
  async function enroll(x: Awaited<ReturnType<typeof fixture>>, orgs: string[]) {
    await x.f.db.exec(R_UP);
    await x.f.db.query("SELECT sessions.ingest_fanout_r_custodian_accept('custodian-a',ARRAY['erased_history','presql_buffered'],$1)", [hx("f")]);
    for (const org of orgs) {
      for (const [kind, d] of [["erased_history", hx("1")], ["presql_buffered", hx("2")]] as const)
        await x.f.db.query("SELECT sessions.ingest_fanout_r_attest($1,$2,'custodian-a',$3,'-infinity','infinity')", [org, kind, d]);
      await x.f.db.query("SELECT sessions.ingest_fanout_r_enroll($1,gen_random_uuid(),$2,$3)", [org, hx("1"), hx("2")]);
    }
  }
  /** The org's accepted stage keys, as the pre-flight reads them. */
  const stages = async (x: Awaited<ReturnType<typeof fixture>>, org: string) =>
    (await x.f.db.query<{ k: string; sha: string }>(`SELECT s.stage_key k, s.stage_sha256 sha FROM sessions.ingest_buffer_outbox o JOIN sessions.ingest_stage_intents s ON s.stage_token=o.active_stage_token
      WHERE o.org_id=$1 AND o.state='buffered' AND s.receipt_state='acknowledged'`, [org])).rows;
  const events = async (x: Awaited<ReturnType<typeof fixture>>) => (await x.one("SELECT count(*)::int n FROM sessions.ingest_org_admission_hold_events")).n;

  test("pass: a real accepted (undrained) stage; dry and install agree, and the install then installs (the later checks still ran: fan-out R proven)", async () => {
    const x = await fixture();
    await enroll(x, [A]);
    expect(await x.upload(A)).toBe("accepted");
    expect(await stages(x, A)).toHaveLength(1);
    const d = await cli(x, dryArgv([A]), {});
    expect(d.summary.per_org[0]).toMatchObject({ verdict: "ready", hold: "absent", fanout: "proven", preflight: "pass" });
    const i = await cli(x, installArgv, approvedA);
    expect(i.ok).toBe(true);
    expect(i.summary.per_org[0]).toMatchObject({ verdict: "installed", hold: "held", preflight: "pass" });
    expect(i.preflightClients()).toBe(1);
    expect(i.made.every((m) => m.ended)).toBe(true); // every client closed
  });

  test("REGRESSION: a retained valid drained marker with the stage object gone (or other bytes) refuses preflight_erase_refusal in dry AND install, before any hold session: no hold, no event", async () => {
    for (const breakIt of [(st: ObjectStore, k: string) => st.delete(objectKey(k)), (st: ObjectStore, k: string) => st.put(objectKey(k), new TextEncoder().encode("other bytes"), {})]) {
      const x = await fixture();
      await enroll(x, [A]);
      expect(await x.upload(A)).toBe("accepted");
      const [s] = await stages(x, A);
      const store = x.f.deps.target.store as ObjectStore;
      await store.put(objectKey(s!.k + ".drained.json"), new TextEncoder().encode(JSON.stringify({ v: 1, kind: "buffered-drained", outcome: "drained", at: "2030-01-02T00:00:00.000Z", staged_sha256: s!.sha })), {});
      expect((await cli(x, dryArgv([A]), {})).summary.per_org[0]).toMatchObject({ verdict: "ready", preflight: "pass" }); // the control: intact + marker = drained
      await breakIt(store, s!.k);
      const d = await cli(x, dryArgv([A]), {});
      expect(d.summary.per_org[0]).toMatchObject({ verdict: "refused", refused: "preflight_erase_refusal", preflight: "refused", hold: "absent" });
      const i = await cli(x, installArgv, approvedA);
      expect(i.ok).toBe(false);
      expect(i.summary.per_org[0]).toMatchObject({ verdict: "refused", refused: "preflight_erase_refusal", preflight: "refused", hold: "not_read", epoch_hash: null });
      expect(i.made).toHaveLength(1); // ONLY the pre-flight's client: no hold session was ever opened (so no _install, no org key)
      expect(i.made[0]!.queries.some((q) => /hold|_install/i.test(q))).toBe(false);
      expect((await x.status(A)).hold).toBeNull();
      expect(await events(x)).toBe(0);
    }
  });

  test("erase history uncovered (062340 coverage ended) refuses the install before any hold session", async () => {
    const x = await fixture();
    await enroll(x, [A]);
    await x.f.db.query("INSERT INTO sessions.ingest_org_erasure_history_coverage (kind) VALUES ('ended')");
    const i = await cli(x, installArgv, approvedA);
    expect(i.summary.per_org[0]).toMatchObject({ verdict: "refused", refused: "preflight_erase_history_uncovered", preflight: "refused" });
    expect(i.made).toHaveLength(1);
    expect((await x.status(A)).hold).toBeNull();
    expect(await events(x)).toBe(0);
  });

  test("disposal: an unavailable pre-flight closes its connection and the next org gets a FRESH one (never reused); the install fails closed", async () => {
    const x = await fixture();
    await enroll(x, [A, B]);
    const d = await cli(x, dryArgv([A, B]), {}, { fault: { showFails: 1 } });
    const rows = by(d.summary);
    const refusedOrgs = Object.values(rows).filter((r: any) => r.refused === "preflight_evidence_unavailable");
    expect(refusedOrgs).toHaveLength(1);
    expect(Object.values(rows).filter((r: any) => r.preflight === "pass")).toHaveLength(1);
    expect(d.preflightClients()).toBe(2); // the failed one was discarded, a fresh one served the other org
    expect(d.made.every((m) => m.ended)).toBe(true);
    const i = await cli(x, installArgv, approvedA, { fault: { showFails: 1 } });
    expect(i.summary.per_org[0]).toMatchObject({ verdict: "refused", refused: "preflight_evidence_unavailable", preflight: "refused", hold: "not_read" });
    expect(i.made).toHaveLength(1);
    expect((await x.status(A)).hold).toBeNull();
  });

  test("a store that fails reads is unavailable evidence, never a pass (fail closed through the entrypoint)", async () => {
    const x = await fixture();
    await enroll(x, [A]);
    expect(await x.upload(A)).toBe("accepted");
    const broken = new Proxy(x.f.deps.target.store as ObjectStore, { get(t, p) { if (p === "getObject") return async () => { throw new Error("network"); }; const v = Reflect.get(t, p); return typeof v === "function" ? v.bind(t) : v; } });
    const i = await cli(x, installArgv, approvedA, { store: broken });
    expect(i.summary.per_org[0]).toMatchObject({ refused: "preflight_evidence_unavailable", preflight: "refused" });
    expect((await x.status(A)).hold).toBeNull();
  });
});
