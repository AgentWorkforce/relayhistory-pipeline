import { afterAll, afterEach, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { zstdDecompressSync } from "node:zlib";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { ObjectStoreError, objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import { CANDIDATE_KEYS, HOLD_PREFLIGHT_CODES, NO_HEAD_PARITY_MAX_AGE_SECONDS, acceptedProofKey, exportAcceptedStages, failureCode, exportLockKey, holdPreflight, jcs, scopedExportSql, utf8Compare, verifyAcceptedStages, type ExportOptions, type ExportSql, type HoldPreflightInput, type VerifyInput } from "../accepted-stage-export.ts";
import { ACCEPTED_SUFFIX, SUPERSEDED_SUFFIX, acceptedCompleteKey, acquireDrainLock, drainBufferedBatches, parseAcceptedComplete, parseAcceptedMarker } from "../buffered-drain.ts";
import { applyFenceChange, fenceEpoch, orgFenceAuthorityKey, s3LedgerKeys, s3LedgerObjects, sessionKeyHash } from "../ledger-s3.ts";
import { BUFFER_STAGE_MAX_BYTES, prepareBufferedStage, putBufferedStage, stagedKey } from "../staging.ts";
import type { Group } from "../writer.ts";
import { parseExportArgs, parseMaxAge, resolveNoHeadParity } from "../../../scripts/accepted-stage-export.ts";
import { applySupabaseSchema } from "./pglite-schema.ts";
import { backfillUploadFences } from "../upload-fence-backfill.ts";
import { readLiveStaged, parseStagedKey } from "../buffered-drain.ts";
import { verifyDrainMaterialization } from "../drain-materialization.ts";
import { scratchStore } from "./support.ts";

setDefaultTimeout(120_000);
const ROOT = "96bulls";
// Synthetic tenants, hashes and times only (the repo is public).
const A = { orgId: "org-a", workspaceId: "ws-a", userId: "user-1" };
const C = { orgId: "org-b", workspaceId: "ws-b", userId: "user-3" };
type T = typeof A;
const ORIGIN = "origin-1";
const hex = (c: string) => c.repeat(64);
const sha = (v: string | Uint8Array) => createHash("sha256").update(v).digest("hex");
const POLICY_IDENTITY = hex("1"), POLICY_EPOCH = hex("2"), CLOCK_EPOCH = hex("3"), CLOCK_IDENTITY = hex("4"), GEN = hex("5");
const dec = new TextDecoder();
const enc = new TextEncoder();

let db: PGlite;
beforeAll(async () => {
  db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  // Through the reader whose predicates the export transcribes (20261105047020).
  await applySupabaseSchema(db, { until: "20261105047020_buffered_session_stages_paged.sql" });
  await db.exec("SET session_replication_role = replica");
  await db.query(`INSERT INTO sessions.ingest_lazy_policy (singleton, baseline_mode, generation, source_identity_sha256, control_epoch, privacy_baseline_sha256,
      retention_contract_sha256, source_proof_sha256, issuer, valid_until) VALUES (true, 'lazy-current', $1, $2, $3, $1, $1, $1, 'relayhistory-cloud', now() + interval '1 day')`,
    [GEN, POLICY_IDENTITY, POLICY_EPOCH]);
  await db.query(`INSERT INTO sessions.ingest_receipt_seat_clock (singleton, control_epoch, source_identity_sha256, allocated_high_water, last_seat, baseline, initial_generation)
      VALUES (true, $1, $2, 0, 0, '{}', $3)`, [CLOCK_EPOCH, CLOCK_IDENTITY, GEN]);
  // The reader's per-user gate (owner_buffered_read_scope) holds by default: the role-validation PASS generation (made by
  // the migrator outside the migration set), an ACTIVE privacy authority (so an absent control head is proven absent),
  // and the v2 claim-sessions reader gate on.
  await db.exec(`CREATE TABLE sessions.__96bulls_role_validation(name text PRIMARY KEY, generation text, status text);
    INSERT INTO sessions.__96bulls_role_validation VALUES ('session_directory_search_worker', '${GEN}', 'pass')`);
  await db.exec("UPDATE sessions.ingest_claim_sessions_policy SET write_enabled = true, backfill_complete_at = now(), read_enabled = true");
  await db.exec("SET session_replication_role = origin");
  await setAuthority("active");
});
/** The privacy authority singleton: 'active' (default), 'fenced', or absent (Neon is the authority). */
async function setAuthority(state: "active" | "fenced" | null) {
  await db.exec("SET session_replication_role = replica");
  await db.exec("DELETE FROM sessions.ingest_privacy_authority");
  if (state === "active") await db.query("INSERT INTO sessions.ingest_privacy_authority (singleton, state, control_epoch, neon_fingerprint_sha256, activated_at) VALUES (true, 'active', $1, $2, now())", [POLICY_EPOCH, hex("6")]);
  if (state === "fenced") await db.query("INSERT INTO sessions.ingest_privacy_authority (singleton, state, control_epoch) VALUES (true, 'fenced', $1)", [POLICY_EPOCH]);
  await db.exec("SET session_replication_role = origin");
}
type Head = { version: number; digest: string; kind: "selection" | "reset"; epoch?: string; pending?: boolean };
/** The mirrored control head (ingest_source_control_heads) and, unless `receipts: false`, receipts 1..version. */
async function putHead(t: T, h: Head, o: { receipts?: { version: number; digest: string; kind: string; epoch?: string }[] } = {}) {
  await db.exec("SET session_replication_role = replica");
  await db.query(`INSERT INTO sessions.ingest_source_control_heads (org_id, workspace_id, user_id, epoch, version, digest, kind, payload, pending)
    VALUES ($1,$2,$3,$4,$5,$6,$7,'{}',$8)`, [t.orgId, t.workspaceId, t.userId, h.epoch ?? POLICY_EPOCH, h.version, h.digest, h.kind, h.pending ?? false]);
  const receipts = o.receipts ?? Array.from({ length: h.version }, (_, i) => ({ version: i + 1, digest: i + 1 === h.version ? h.digest : hex("a"), kind: i + 1 === h.version ? h.kind : "selection" }));
  for (const r of receipts)
    await db.query(`INSERT INTO sessions.ingest_control_receipts (org_id, workspace_id, user_id, epoch, version, digest, kind, result, schema_generation)
      VALUES ($1,$2,$3,$4,$5,$6,$7,'{}',$8)`, [t.orgId, t.workspaceId, t.userId, r.epoch ?? POLICY_EPOCH, r.version, r.digest, r.kind, GEN]);
  await db.exec("SET session_replication_role = origin");
}
/**
 * The owner's G2 parity proof for the user, as the writer contract computes it (owner_buffered_parity_expected), bound
 * to the user's mirrored head (or no head). Recomputed from SQL's current deletion and reset sets.
 */
async function prove(t: T) {
  await db.exec("SET session_replication_role = replica");
  await db.query("DELETE FROM sessions.owner_buffered_parity WHERE org_id = $1 AND workspace_id = $2 AND user_id = $3", [t.orgId, t.workspaceId, t.userId]);
  await db.query(`INSERT INTO sessions.owner_buffered_parity (org_id, workspace_id, user_id, cutover_epoch, head_epoch, head_version, head_digest, head_kind, no_head,
      privacy_baseline_sha256, deletion_set_digest, reset_set_digest, target_lineage_digest, target_generation)
    SELECT $1, $2, $3, $4, h.epoch, h.version, h.digest, h.kind, h.org_id IS NULL, $5, e.deletion_set_digest, e.reset_set_digest, e.target_lineage_digest, e.target_generation
      FROM (SELECT 1) AS one
      LEFT JOIN sessions.ingest_source_control_heads AS h ON h.org_id = $1 AND h.workspace_id = $2 AND h.user_id = $3
     CROSS JOIN LATERAL sessions.owner_buffered_parity_expected($1, $2, $3, $4, h.version, h.digest, h.kind) AS e`,
    [t.orgId, t.workspaceId, t.userId, POLICY_EPOCH, GEN]);
  await db.exec("SET session_replication_role = origin");
}
afterAll(async () => { await db.close(); });
let cleanup: (() => void)[] = [];
afterEach(async () => {
  cleanup.forEach((c) => c());
  cleanup = [];
  await db.exec(`SET session_replication_role = replica;
    DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.ingest_lazy_ack_decisions; DELETE FROM sessions.ingest_lazy_native_slots;
    DELETE FROM sessions.ingest_receipt_seats; DELETE FROM sessions.ingest_stage_intents; DELETE FROM sessions.ingest_claim_attempts;
    DELETE FROM sessions.ingest_batches; DELETE FROM sessions.ingest_fence_versions; DELETE FROM sessions.upload_deletions; DELETE FROM sessions.upload_resets;
    DELETE FROM sessions.ingest_claim_sessions; DELETE FROM sessions.owner_buffered_parity; DELETE FROM sessions.ingest_source_control_heads;
    DELETE FROM sessions.ingest_control_receipts;
    UPDATE sessions.ingest_lazy_policy SET valid_until = now() + interval '1 day';
    UPDATE sessions.ingest_claim_sessions_policy SET write_enabled = true, backfill_complete_at = now(), read_enabled = true;
    SET session_replication_role = origin;`);
  await setAuthority("active");
});
function scratch(): ObjectStore {
  const s = scratchStore();
  cleanup.push(s.done);
  return s.store;
}

type SeedGroup = { source: string; session: string; records: { id: string; rev: number; accepted?: boolean }[] };
interface Seeded { key: string; sha256: string; groups: SeedGroup[] }
let seat = 0;
/**
 * One buffered batch, fully in SQL, as admission left it under the lazy policy: committed batch, claim (records,
 * epochs, admission version 0 = no control yet), acknowledged active stage, outbox row, and per line its receipt seat,
 * native slot and ACK decision. The ACK candidate key is computed in SQL with the reader's exact expression.
 */
async function seed(t: T, groups: SeedGroup[], o: { claimEpoch?: number; fenceVersion?: number; receipt?: "acknowledged" | "preparing"; active?: boolean;
  batchState?: "committed" | "pending"; key?: string; sha256?: string; digest?: string; claim?: string; admVersion?: number; prove?: boolean } = {}): Promise<Seeded> {
  const batchId = randomUUID(), digest = o.digest ?? sha(batchId), claim = o.claim ?? randomUUID(), token = randomUUID();
  const sha256 = o.sha256 ?? sha(token);
  const key = o.key ?? stagedKey(ROOT, { org_id: t.orgId, workspace_id: t.workspaceId, origin_id: ORIGIN, user_id: t.userId, batch_digest: digest, claim_token: claim }, sha256, "buffered-batches");
  const epoch = o.claimEpoch ?? 0;
  let ord = 0;
  const groupOrdinals = groups.map((g) => g.records.map(() => ord++));
  const lines = groups.flatMap((g, gi) => g.records.map((r, j) => ({ ord: groupOrdinals[gi]![j]!, g, r, digest: sha(`${r.id}:${r.rev}`) })));
  const records = lines.map((l) => ({ ord: l.ord, source: l.g.source, session_id: l.g.session, record_id: l.r.id, revision: l.r.rev, digest: l.digest }));
  const sessions = [...new Map(groups.map((g) => [JSON.stringify([g.source, g.session]), g])).values()];
  const epochs = sessions.map((g) => ({ source: g.source, session_id: g.session, epoch, reset_epoch: 0 }));
  const committed = (o.batchState ?? "committed") === "committed";
  await db.exec("SET session_replication_role = replica");
  await db.query(`INSERT INTO sessions.ingest_batches (org_id, workspace_id, origin_id, batch_id, user_id, digest, receipt_id, state, committed_at, publication_state)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,${committed ? "now()" : "NULL"},'buffered')`, [t.orgId, t.workspaceId, ORIGIN, batchId, t.userId, digest, `rhr_${hex("c")}`, committed ? "committed" : "pending"]);
  await db.query(`INSERT INTO sessions.ingest_claim_attempts (claim_token, org_id, workspace_id, user_id, origin_id, batch_id, digest, epochs, records, reset_epoch, source_control_version, source_identity_sha256)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb,0,$11,$10)`, [claim, t.orgId, t.workspaceId, t.userId, ORIGIN, batchId, digest, JSON.stringify(epochs), JSON.stringify(records), POLICY_IDENTITY, o.admVersion ?? 0]);
  // The v2 claim-sessions side rows (044080), as admission writes them while its writer is on.
  for (const g of sessions)
    await db.query(`INSERT INTO sessions.ingest_claim_sessions (claim_token, source, session_id, org_id, workspace_id, user_id, origin_id, batch_id, digest, reset_epoch, accepted_at)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,0,now())`, [claim, g.source, g.session, t.orgId, t.workspaceId, t.userId, ORIGIN, batchId, digest]);
  await db.query(`INSERT INTO sessions.ingest_stage_intents (stage_token, claim_token, org_id, workspace_id, user_id, origin_id, batch_id, digest, stage_key, stage_sha256, stage_bytes, group_ordinals, reset_epoch, receipt_state, cleanup_state, expires_at)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,100,$11::jsonb,0,$12,'live',now() + interval '1 day')`,
    [token, claim, t.orgId, t.workspaceId, t.userId, ORIGIN, batchId, digest, key, sha256, JSON.stringify(groupOrdinals), o.receipt ?? "acknowledged"]);
  if (o.active !== false)
    await db.query(`INSERT INTO sessions.ingest_buffer_outbox (org_id, workspace_id, origin_id, batch_id, user_id, digest, active_stage_token, state) VALUES ($1,$2,$3,$4,$5,$6,$7,'buffered')`,
      [t.orgId, t.workspaceId, ORIGIN, batchId, t.userId, digest, token]);
  for (const l of lines) {
    const seatKey = sha(`seat:${claim}:${l.ord}`), slotKey = sha(`slot:${claim}:${l.ord}`);
    await db.query(`INSERT INTO sessions.ingest_receipt_seats (key_sha256, key_material, seat, first_digest, source, session_id, fence_epoch) VALUES ($1,'[]',$2,$3,$4,$5,$6)`,
      [seatKey, ++seat, l.digest, l.g.source, l.g.session, epoch]);
    await db.query(`INSERT INTO sessions.ingest_lazy_native_slots (key_sha256, key_material, org_id, workspace_id, origin_id, record_id, source_identity_sha256, control_epoch,
        initialized_witness_sha256, current_owner, current_source, current_session, current_revision, current_digest, current_reset_epoch, current_fence_epoch, current_seat_key)
      VALUES ($1,'[]',$2,$3,$4,$5,$6,$7,$6,$8,$9,$10,$11,$12,0,$13,$14)`,
      [slotKey, t.orgId, t.workspaceId, ORIGIN, l.r.id, POLICY_IDENTITY, POLICY_EPOCH, t.userId, l.g.source, l.g.session, l.r.rev, l.digest, epoch, seatKey]);
    await db.query(`INSERT INTO sessions.ingest_lazy_ack_decisions (claim_token, ord, native_key_sha256, native_lineage, candidate_key_sha256, candidate_digest, first_digest,
        body_accepted, seat_key_sha256, reset_epoch, fence_epoch, generation, source_control_version, source_witness_sha256)
      SELECT $1, $2, $3, 0, encode(sha256(convert_to(jsonb_build_array('buffer-first-ack-seat-v1', $4::text, $5::text, $6::text, $7::text, $8::text, $9::text,
               $10::text, $11::text, '0'::text, $12::text, $13::text, $14::text)::text, 'UTF8')), 'hex'),
             $15, $15, $16, $17, 0, $18, $19, $20, $19`,
      [claim, l.ord, slotKey, CLOCK_EPOCH, CLOCK_IDENTITY, t.orgId, t.workspaceId, t.userId, ORIGIN, l.r.id, String(l.r.rev), l.g.source, l.g.session, String(epoch),
        l.digest, l.r.accepted !== false, seatKey, epoch, GEN, o.admVersion ?? 0]);
  }
  if (o.fenceVersion !== undefined)
    for (const g of sessions)
      await db.query(`INSERT INTO sessions.ingest_fence_versions (org_id, workspace_id, user_id, origin_id, source, session_id, epoch) VALUES ($1,$2,$3,$4,$5,$6,$7)
        ON CONFLICT (org_id, workspace_id, user_id, origin_id, source, session_id) DO UPDATE SET epoch = excluded.epoch`,
        [t.orgId, t.workspaceId, t.userId, ORIGIN, g.source, g.session, o.fenceVersion]);
  await db.exec("SET session_replication_role = origin");
  if (o.prove !== false) await prove(t);
  return { key, sha256, groups };
}

function recordingSql(log: string[]): ExportSql {
  return { async query(text, params) { log.push(text.trim()); return { rows: (await db.query(text, params as unknown[])).rows as Record<string, unknown>[] }; } };
}
const run = (store: ObjectStore, over: Partial<ExportOptions> = {}, log: string[] = []) =>
  exportAcceptedStages({ sql: recordingSql(log), store, keyRoot: ROOT, dryRun: false, nowMs: () => 1_893_542_400_000, ...over });
const exists = async (store: ObjectStore, key: string) => (await store.head(objectKey(key))) !== undefined;
const readText = async (store: ObjectStore, key: string) => dec.decode(await readAll(await store.get(objectKey(key))));
const verdict = async (store: ObjectStore, key: string) => parseAcceptedMarker(await readText(store, key + ACCEPTED_SUFFIX));
const backfillFence = (store: ObjectStore, t: T) =>
  s3LedgerObjects(store, ROOT).editFence(s3LedgerKeys(ROOT, t).fence, (f) => ({ next: f, result: undefined }));
async function allKeys(store: ObjectStore): Promise<string[]> {
  const out: string[] = [];
  let cursor: string | undefined;
  do {
    const page = await store.list(objectKey(ROOT), cursor);
    out.push(...page.items.map((i) => `${i.key}@${JSON.stringify(i.version)}`));
    cursor = page.nextCursor;
  } while (cursor);
  return out.sort();
}

const grantAuthority = (store: ObjectStore) =>
  store.put(objectKey(orgFenceAuthorityKey(ROOT, A.orgId)), enc.encode(JSON.stringify({ v: 1, fenceBackfill: "complete", revisionBackfill: "complete",
    ownershipBackfill: "complete", controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: 1, orgId: A.orgId })));
const objectLine = (id: string) => JSON.stringify({ kind: "session_event", origin_id: ORIGIN, record_id: id, revision: "1", operation: "upsert", received_at: "2030-01-02T00:00:00.000Z", payload: { text: id, ts_ms: 1_893_542_400_000 } });
/** A real staged object in S3 for user A, and the same batch in SQL (seed). */
async function stageInBoth(store: ObjectStore, groups: SeedGroup[], o: Parameters<typeof seed>[2] = {}) {
  const claim = randomUUID(), digest = sha(randomUUID());
  const objectGroups: Group[] = groups.map((g) => ({ source: g.source, sessionId: g.session, lines: g.records.map((r) => objectLine(r.id)), meta: g.records.map((r) => [`${r.id}:r${r.rev}`, sha(`${r.id}:${r.rev}`), g.source, g.session]) }));
  let ord = 0;
  const prepared = prepareBufferedStage(ROOT, { claim_token: claim, batch_digest: digest, received_at: "2030-01-02T00:00:00.000Z", org_id: A.orgId, workspace_id: A.workspaceId, origin_id: ORIGIN, user_id: A.userId },
    objectGroups, groups.map((g) => g.records.map(() => ord++)));
  await putBufferedStage(store, prepared);
  return seed(A, groups, { ...o, key: prepared.spec.key, sha256: prepared.spec.sha256, digest, claim });
}
const drain = (store: ObjectStore) => drainBufferedBatches({ store, keyRoot: ROOT, orgs: [A.orgId], dryRun: false, sleep: async () => {},
  decompress: (b) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: BUFFER_STAGE_MAX_BYTES })) });

describe("accepted-stage export (0005 step 0b): SQL's own verdict per stage", () => {
  test("a live stage: SQL's kept lines per object group, and the S3 fence the export saw", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, [{ source: "claude", session: "sess-1", records: [{ id: "a", rev: 1 }, { id: "b", rev: 1 }] }, { source: "claude", session: "sess-2", records: [{ id: "c", rev: 1 }] }]);
    const summary = await run(store);
    expect(summary).toMatchObject({ mode: "execute", rows: 1, live: 1, not_live: 0, written: 1, invalid: 0, failed: 0, orgs: { complete: 1 } });
    const v = (await verdict(store, s.key))!;
    expect(v).toMatchObject({ v: 2, live: true, kept: [[0, 1], [0]], stage_sha256: s.sha256 });
    const fence = (await s3LedgerObjects(store, ROOT).readFence(s3LedgerKeys(ROOT, A).fence)) as { state: "present"; fence: Parameters<typeof fenceEpoch>[0] };
    expect(v.fence).toEqual({ instance: fence.fence.instance, resets: 0, resetsCompleted: 0,
      epochs: { [sessionKeyHash("claude", "sess-1")]: 0, [sessionKeyHash("claude", "sess-2")]: 0 } });
    expect(parseAcceptedComplete(await readText(store, acceptedCompleteKey(ROOT, A.orgId)))).toMatchObject({ stages: 1 });
    const text = JSON.stringify(summary);
    for (const needle of ["org-a", "ws-a", "user-1", ORIGIN, s.sha256, "96bulls"]) expect(text).not.toContain(needle);
  });

  test("finding 1: disabled then re-enabled before the export (the fence version moved past the claim's): not live", async () => {
    const store = scratch();
    await backfillFence(store, A);
    // Claimed under epoch 0; a disable bumped ingest_fence_versions to 1, and the re-enable removed the deletion only.
    const s = await seed(A, [{ source: "claude", session: "sess-1", records: [{ id: "a", rev: 1 }] }], { claimEpoch: 0, fenceVersion: 1 });
    const summary = await run(store);
    expect(summary).toMatchObject({ live: 0, not_live: 1, written: 1 });
    expect(await verdict(store, s.key)).toMatchObject({ live: false, kept: [] });
  });

  test("finding 2: under the lazy policy only body-accepted lines are kept", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, [{ source: "claude", session: "sess-1", records: [{ id: "a", rev: 1 }, { id: "b", rev: 1, accepted: false }] }, { source: "claude", session: "sess-2", records: [{ id: "c", rev: 1 }] }]);
    await run(store);
    expect(await verdict(store, s.key)).toMatchObject({ live: true, kept: [[0], [0]] });
  });

  test("a reset at or after the batch's commit, or a deletion, makes the lines not live (exact, database clock)", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const reset = await seed(A, [{ source: "claude", session: "sess-1", records: [{ id: "a", rev: 1 }] }]);
    await db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id, reset_at) VALUES ($1,$2,$3,'req-1', now() + interval '1 minute')", [A.orgId, A.workspaceId, A.userId]);
    await prove(A); // the owner's proof follows SQL's reset set: the line predicates alone decide here
    await run(store);
    expect((await verdict(store, reset.key))!.live).toBe(false);
    await db.exec("DELETE FROM sessions.upload_resets");
    const deleted = await seed(A, [{ source: "claude", session: "gone", records: [{ id: "b", rev: 1 }] }]);
    await db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,'claude','gone')", [A.orgId, A.workspaceId, A.userId, ORIGIN]);
    await prove(A);
    await run(store);
    expect((await verdict(store, deleted.key))!.live).toBe(false);
    expect((await verdict(store, reset.key))!.live).toBe(true); // the reset is gone: its verdict is rewritten (CAS)
  });

  test("candidates are active, acknowledged stages of committed batches only", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const ok = await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    const preparing = await seed(A, [{ source: "claude", session: "s2", records: [{ id: "b", rev: 1 }] }], { receipt: "preparing" });
    const inactive = await seed(A, [{ source: "claude", session: "s3", records: [{ id: "c", rev: 1 }] }], { active: false }); // e.g. a GC original
    const pending = await seed(A, [{ source: "claude", session: "s4", records: [{ id: "d", rev: 1 }] }], { batchState: "pending" });
    const summary = await run(store);
    expect(summary.rows).toBe(1);
    expect(await exists(store, ok.key + ACCEPTED_SUFFIX)).toBe(true);
    for (const s of [preparing, inactive, pending]) expect(await exists(store, s.key + ACCEPTED_SUFFIX)).toBe(false);
  });

  test("perf shape: candidates read once, each verdict page probes exactly its keys; same result at any page size", async () => {
    // Mixed stages (SQL seeded once): four single-group, one two-group, one hidden by a deletion.
    const keys: string[] = [];
    for (let i = 0; i < 4; i++) keys.push((await seed(A, [{ source: "claude", session: `s${i}`, records: [{ id: `r${i}`, rev: 1 }] }])).key);
    keys.push((await seed(A, [{ source: "claude", session: "g1", records: [{ id: "x", rev: 1 }, { id: "y", rev: 1 }] }, { source: "claude", session: "g2", records: [{ id: "z", rev: 1 }] }])).key);
    await db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,'claude','s2')", [A.orgId, A.workspaceId, A.userId, ORIGIN]);
    await prove(A); // the deletion moved the user's deletion set: re-prove parity, as the writer would
    const results: unknown[] = [];
    for (const pageSize of [1, 2, 1000]) {
      const store = scratch();
      await backfillFence(store, A);
      const log: string[] = [];
      const summary = await run(store, { pageSize }, log);
      // One candidate read for the whole run, then one verdict per page (ceil(5 / pageSize)).
      expect(log.filter((l) => l.startsWith("SELECT s.stage_key, s.org_id")).length).toBe(1);
      expect(log.filter((l) => l.startsWith("WITH pol")).length).toBe(Math.ceil(5 / pageSize));
      expect(log.some((l) => l.includes("s.stage_key > $2"))).toBe(false);
      const { orgs: _o, ...rest } = summary as Record<string, unknown>;
      results.push({ summary: rest, markers: await Promise.all(keys.map(async (k) => { const v = await verdict(store, k); return v && { live: v.live, kept: v.kept }; })) });
    }
    expect(results[1]).toEqual(results[0]);
    expect(results[2]).toEqual(results[0]);
    expect(results[0]).toMatchObject({ summary: { rows: 5, live: 4, not_live: 1, failed: 0, fence_late: 0, invalid: 0 } });
    // The two-group stage keeps both groups (aggregated once per page, not per stage).
    expect((results[0] as { markers: unknown[] }).markers[4]).toEqual({ live: true, kept: [[0, 1], [0]] });
  });

  test("SQL: every page its own short read-only transaction, checked, always rolled back", async () => {
    const store = scratch();
    await backfillFence(store, A);
    for (let i = 0; i < 3; i++) await seed(A, [{ source: "claude", session: `s${i}`, records: [{ id: `r${i}`, rev: 1 }] }]);
    const log: string[] = [];
    await run(store, { pageSize: 1 }, log);
    const txs: string[][] = [];
    for (const s of log) {
      if (s.startsWith("BEGIN")) txs.push([]);
      txs[txs.length - 1]!.push(s);
    }
    expect(txs.length).toBeGreaterThanOrEqual(4); // orgs + one per page + the empty last page
    for (const tx of txs) {
      expect(tx[0]).toBe("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
      expect(tx[1]).toBe("SHOW transaction_read_only");
      expect(tx.at(-1)).toBe("ROLLBACK");
      for (const s of tx.slice(2, -1)) expect(s).toMatch(/^(SELECT|WITH|SET LOCAL statement_timeout = \d+$)/);
    }
    const notReadOnly: ExportSql = { async query(text) { return { rows: text.startsWith("SHOW") ? [{ transaction_read_only: "off" }] : [] }; } };
    await expect(exportAcceptedStages({ sql: notReadOnly, store, keyRoot: ROOT, dryRun: false })).rejects.toThrow("export_not_read_only");
  });

  test("a rerun is a no-op; dry run writes nothing; org scope; completion objects renewed only on a clean run", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await backfillFence(store, C);
    await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    await seed(C, [{ source: "claude", session: "s9", records: [{ id: "z", rev: 1 }] }]);
    const dry = await run(store, { dryRun: true });
    expect(dry).toMatchObject({ mode: "dry_run", would_write: 2, written: 0, orgs: { would_complete: 2, complete: 0 } });
    const beforeDry = (await allKeys(store)).filter((k) => !k.includes("upload-fences"));
    expect(beforeDry).toEqual([]);
    const scopedLog: string[] = [];
    const scoped = await run(store, { orgs: ["org-b"] }, scopedLog);
    expect(scoped).toMatchObject({ rows: 1, written: 1, orgs: { complete: 1 } });
    // The SQL actually sent by a scoped run: no generic "$1 IS NULL OR" branch, custom plans in each read-only tx.
    expect(scopedLog.some((l) => l.includes("$1::text[] IS NULL OR"))).toBe(false);
    expect(scopedLog.some((l) => l.includes("o.org_id = ANY($1::text[])"))).toBe(true);
    expect(scopedLog).toContain("SET LOCAL plan_cache_mode = force_custom_plan");
    const unscopedLog: string[] = [];
    await run(store, {}, unscopedLog);
    expect(unscopedLog.some((l) => l.includes("($1::text[] IS NULL OR o.org_id = ANY($1::text[]))"))).toBe(true);
    expect(unscopedLog).not.toContain("SET LOCAL plan_cache_mode = force_custom_plan");
    // Everything but the export's own lease (renewed and released by every run) is untouched by a rerun.
    // The completion objects are renewed by every execute run (revoked first, rewritten on a clean finish: P2-1).
    const completion = (k: string) => k.startsWith(`${ROOT}/.drain/accepted-stages/`);
    const settled = async () => (await allKeys(store)).filter((k) => !k.startsWith(exportLockKey(ROOT)) && !completion(k));
    const before = await settled();
    const again = await run(store);
    expect(again).toMatchObject({ rows: 2, written: 0, updated: 0, already: 2, orgs: { complete: 0, already_complete: 2 } });
    expect(await settled()).toEqual(before);
    for (const org of [A.orgId, C.orgId]) expect(parseAcceptedComplete(await readText(store, acceptedCompleteKey(ROOT, org)))).toMatchObject({ stages: 1 });
    await expect(run(store, { orgs: ["../x"] })).rejects.toThrow("export_org_invalid");
  });

  test("a user with no S3 fence yet: SQL's verdict is kept with no fence view (the drain then refuses until re-exported)", async () => {
    const store = scratch();
    const s = await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    const summary = await run(store);
    expect(summary).toMatchObject({ live: 1, fence_absent: 1 });
    expect(await verdict(store, s.key)).toMatchObject({ live: true, fence: null });
  });

  test("finding 9: one export at a time (the drain's fenced lease, its own key)", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    const held = await acquireDrainLock(store, ROOT, { holder: "export-other", ttlMs: 60_000, now: () => 1_893_542_400_000, key: exportLockKey(ROOT) });
    await expect(run(store)).rejects.toThrow("drain_locked");
    await expect(run(store, { dryRun: true })).rejects.toThrow("drain_locked");
    await held.release();
    expect((await run(store)).written).toBe(1);
  });

  test("a row whose key does not bind is never written and leaves the org incomplete", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const misfiled = stagedKey(ROOT, { org_id: A.orgId, workspace_id: A.workspaceId, origin_id: ORIGIN, user_id: "user-9", batch_digest: sha("x"), claim_token: randomUUID() }, sha("y"), "buffered-batches");
    await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }], { key: misfiled });
    const summary = await run(store);
    expect(summary).toMatchObject({ rows: 1, invalid: 1, orgs: { complete: 0, incomplete: 1 } });
    expect(await exists(store, misfiled + ACCEPTED_SUFFIX)).toBe(false);
  });

  test("FULL then export then drain: the owned lazy slots the FULL indexes are materialized, proven record by record", async () => {
    const store = scratch();
    await grantAuthority(store);
    const make = (groups: SeedGroup[], o: Parameters<typeof seed>[2] = {}) => stageInBoth(store, groups, o);
    await make([{ source: "claude", session: "s1", records: [{ id: "m1", rev: 1 }, { id: "m2", rev: 1 }] }, { source: "claude", session: "s2", records: [{ id: "m3", rev: 1 }] }]);
    // The real FULL (fences, ownership, revisions): the revisions section indexes each owned slot with its digest.
    const full = await backfillUploadFences({ sql: recordingSql([]), store, keyRoot: ROOT, dryRun: false, sleep: async () => {} });
    expect(full.revisions.slot_rows).toBe(3);
    const io = s3LedgerObjects(store, ROOT), keys = s3LedgerKeys(ROOT, A);
    expect((await io.readIndex(keys.revisions(ORIGIN, "m1")))?.doc.records.m1?.[2]).toBe(sha("m1:1"));
    expect(await run(store)).toMatchObject({ live: 1 });
    const decompress = (b: Uint8Array) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: BUFFER_STAGE_MAX_BYTES }));
    const drained = await drainBufferedBatches({ store, keyRoot: ROOT, orgs: [A.orgId], dryRun: false, sleep: async () => {}, decompress });
    // main's drain counted these already_stored and wrote no canonical line.
    expect(drained.objects.drained).toBe(1);
    expect(drained.lines).toMatchObject({ candidate: 3, written: 3, materialized: 3, already_stored: 0 });
    const deps = {
      list: async (prefix: string) => (await allKeys(store)).map((k) => k.slice(0, k.lastIndexOf("@"))).filter((k) => k.startsWith(prefix)),
      readStaged: (k: string) => readLiveStaged(store, k, decompress), parseStagedKey,
    };
    const proof = await verifyDrainMaterialization({ store, keyRoot: ROOT, orgId: A.orgId, decompress }, deps);
    expect(proof.failures).toEqual([]);
    expect(proof).toMatchObject({ ok: true, exact: 3 });
  });

  test("end to end: the drain writes exactly the lines SQL keeps, and nothing of a stage SQL hides", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await grantAuthority(store);
    const make = (groups: SeedGroup[], o: Parameters<typeof seed>[2] = {}) => stageInBoth(store, groups, o);
    await make([{ source: "claude", session: "kept", records: [{ id: "yes", rev: 1 }, { id: "no", rev: 1, accepted: false }] }]);
    await make([{ source: "claude", session: "reenabled", records: [{ id: "hidden", rev: 1 }] }], { fenceVersion: 1 });
    expect(await run(store)).toMatchObject({ live: 1, not_live: 1 });
    const drained = await drainBufferedBatches({ store, keyRoot: ROOT, orgs: [A.orgId], dryRun: false, sleep: async () => {},
      decompress: (b) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: BUFFER_STAGE_MAX_BYTES })) });
    expect(drained.objects).toMatchObject({ drained: 1, stage_not_live: 1, accepted_mismatch: 0, stage_export_missing: 0 });
    expect(drained.lines).toMatchObject({ written: 1, not_kept: 1 });
    // A control after the export moves the S3 fence: the next stage waits for a fresh export.
    const third = await make([{ source: "claude", session: "later", records: [{ id: "x", rev: 1 }] }]);
    await run(store);
    await s3LedgerObjects(store, ROOT).editFence(s3LedgerKeys(ROOT, A).fence, (f) => {
      applyFenceChange(f, { deletions: [{ originId: ORIGIN, sessions: [["claude", "later"]] }] });
      return { next: f, result: undefined };
    });
    const after = await drainBufferedBatches({ store, keyRoot: ROOT, orgs: [A.orgId], dryRun: false, sleep: async () => {},
      decompress: (b) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: BUFFER_STAGE_MAX_BYTES })) });
    expect(after.objects.fence_moved_since_export).toBe(1);
    expect(await exists(store, third.key + ".drained.json")).toBe(false);
  });


  // ---- second review: the reader's per-user gate (3), the control head (4), the gate-off path (5), fence order (6),
  // stale sidecars (7) ----

  const one = [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }];
  /** Export, then the stage's verdict and the summary. */
  const exportOne = async (store: ObjectStore, s: Seeded) => {
    const summary = await run(store);
    return { summary, v: (await verdict(store, s.key))! };
  };

  test("finding 3: a fenced privacy authority hides every user (counted with a reason)", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    await setAuthority("fenced");
    const { summary, v } = await exportOne(store, s);
    expect(v.live).toBe(false);
    expect(summary).toMatchObject({ live: 0, not_live: 1, gated: { privacy_fenced: 1 } });
  });

  test("finding 3: an expired lazy policy hides the user", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    await db.exec("UPDATE sessions.ingest_lazy_policy SET valid_until = now() - interval '1 second'");
    const { summary, v } = await exportOne(store, s);
    expect(v.live).toBe(false);
    expect(summary.gated).toMatchObject({ policy_invalid: 1 });
  });

  test("finding 3: no parity row, or one whose digests no longer match SQL, hides the user", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one, { prove: false });
    // With no head, a missing proof fails the absent-head proof first (head_unproven); with a head it is parity_missing.
    expect((await exportOne(store, s)).summary.gated).toMatchObject({ head_unproven: 1 });
    expect((await verdict(store, s.key))!.live).toBe(false);
    await prove(A);
    expect((await exportOne(store, s)).v.live).toBe(true);
    // A deletion of ANOTHER session after the proof: the line predicates still pass, the deletion-set digest does not.
    await db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,'claude','other')", [A.orgId, A.workspaceId, A.userId, ORIGIN]);
    const after = await exportOne(store, s);
    expect(after.v.live).toBe(false);
    expect(after.summary.gated).toMatchObject({ parity_mismatch: 1 });
  });

  test("finding 3: a control pending at the head hides the user", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await putHead(A, { version: 1, digest: hex("d"), kind: "selection", pending: true });
    const s = await seed(A, one, { admVersion: 1 });
    const { summary, v } = await exportOne(store, s);
    expect(v.live).toBe(false);
    expect(summary.gated).toMatchObject({ head_pending: 1 });
  });

  test("finding 4: the mirrored head proves receipts 1..v (tip digest and kind) and sets the admission version", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await putHead(A, { version: 2, digest: hex("d"), kind: "reset" });
    const ok = await seed(A, one, { admVersion: 2 });
    const older = await seed(A, [{ source: "claude", session: "s2", records: [{ id: "b", rev: 1 }] }], { admVersion: 1 });
    const summary = await run(store);
    expect((await verdict(store, ok.key))!.live).toBe(true);
    // Admitted before the latest control: not live by design (the drain's fence recheck covers later controls).
    expect((await verdict(store, older.key))!.live).toBe(false);
    expect(summary).toMatchObject({ live: 1, not_live: 1 });
  });

  test("finding 4: never max(receipts): a head behind the receipts, a gap, a foreign epoch or a tip mismatch is not live", async () => {
    const cases: [string, (t: T) => Promise<number>][] = [
      // The head says 1; receipts run to 2 (max would say 2, the claim's version).
      ["head behind receipts", async (t) => { await putHead(t, { version: 1, digest: hex("d"), kind: "selection" }, { receipts: [{ version: 1, digest: hex("d"), kind: "selection" }, { version: 2, digest: hex("e"), kind: "selection" }] }); return 2; }],
      ["gap", async (t) => { await putHead(t, { version: 2, digest: hex("d"), kind: "selection" }, { receipts: [{ version: 2, digest: hex("d"), kind: "selection" }] }); return 2; }],
      ["tip digest", async (t) => { await putHead(t, { version: 2, digest: hex("d"), kind: "selection" }, { receipts: [{ version: 1, digest: hex("a"), kind: "selection" }, { version: 2, digest: hex("e"), kind: "selection" }] }); return 2; }],
      ["tip kind", async (t) => { await putHead(t, { version: 1, digest: hex("d"), kind: "selection" }, { receipts: [{ version: 1, digest: hex("d"), kind: "reset" }] }); return 1; }],
      ["foreign-epoch receipt", async (t) => { await putHead(t, { version: 1, digest: hex("d"), kind: "selection" }, { receipts: [{ version: 1, digest: hex("d"), kind: "selection" }, { version: 1, digest: hex("d"), kind: "selection", epoch: hex("9") }] }); return 1; }],
      ["foreign-epoch head", async (t) => { await putHead(t, { version: 1, digest: hex("d"), kind: "selection", epoch: hex("9") }, { receipts: [{ version: 1, digest: hex("d"), kind: "selection", epoch: hex("9") }] }); return 1; }],
      ["no head, receipts", async (t) => {
        await db.exec("SET session_replication_role = replica");
        await db.query(`INSERT INTO sessions.ingest_control_receipts (org_id, workspace_id, user_id, epoch, version, digest, kind, result, schema_generation) VALUES ($1,$2,$3,$4,1,$5,'selection','{}',$6)`, [t.orgId, t.workspaceId, t.userId, POLICY_EPOCH, hex("d"), GEN]);
        await db.exec("SET session_replication_role = origin");
        return 1;
      }],
    ];
    for (const [name, arrange] of cases) {
      const store = scratch();
      await backfillFence(store, A);
      const version = await arrange(A);
      const s = await seed(A, one, { admVersion: version });
      const { v, summary } = await exportOne(store, s);
      expect([name, v.live]).toEqual([name, false]);
      expect([name, summary.live]).toEqual([name, 0]);
      await db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_source_control_heads; DELETE FROM sessions.ingest_control_receipts;
        DELETE FROM sessions.owner_buffered_parity; DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;`);
    }
  });

  test("finding 4: an absent head counts as 0 only when proven (an active privacy authority); else not live", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    expect((await exportOne(store, s)).v.live).toBe(true);
    await setAuthority(null); // Neon is the authority: the Supabase mirror may lack a head
    const { summary, v } = await exportOne(store, s);
    expect(v.live).toBe(false);
    expect(summary.gated).toMatchObject({ head_unproven: 1 });
  });

  test("finding 4 (third round): an absent head is 0 only with an active authority on the policy's epoch, no receipt anywhere, and a no-head proof", async () => {
    const cases: [string, () => Promise<void>][] = [
      ["authority on another epoch", async () => {
        await db.exec("SET session_replication_role = replica");
        await db.query("UPDATE sessions.ingest_privacy_authority SET control_epoch = $1", [hex("9")]);
        await db.exec("SET session_replication_role = origin");
      }],
      ["a receipt on another epoch", async () => {
        await db.exec("SET session_replication_role = replica");
        await db.query(`INSERT INTO sessions.ingest_control_receipts (org_id, workspace_id, user_id, epoch, version, digest, kind, result, schema_generation) VALUES ($1,$2,$3,$4,1,$5,'selection','{}',$6)`, [A.orgId, A.workspaceId, A.userId, hex("9"), hex("d"), GEN]);
        await db.exec("SET session_replication_role = origin");
        await prove(A);
      }],
      ["no parity row", async () => {
        await db.exec("SET session_replication_role = replica; DELETE FROM sessions.owner_buffered_parity; SET session_replication_role = origin;");
      }],
      ["a parity row proving a head", async () => {
        await db.exec("SET session_replication_role = replica");
        await db.query("UPDATE sessions.owner_buffered_parity SET no_head = false, head_epoch = $1, head_version = 1, head_digest = $2, head_kind = 'selection'", [POLICY_EPOCH, hex("d")]);
        await db.exec("SET session_replication_role = origin");
      }],
    ];
    for (const [name, arrange] of cases) {
      const store = scratch();
      await backfillFence(store, A);
      const s = await seed(A, one);
      expect([name, (await exportOne(store, s)).v.live]).toEqual([name, true]); // all four hold: version 0
      await arrange();
      const { summary, v } = await exportOne(store, s);
      expect([name, v.live, summary.gated]).toEqual([name, false, { head_unproven: 1 }]);
      await db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_control_receipts; DELETE FROM sessions.owner_buffered_parity;
        DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;`);
      await setAuthority("active");
    }
  });

  test("finding 3: with a proven head, a missing parity row is parity_missing", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await putHead(A, { version: 1, digest: hex("d"), kind: "selection" });
    const s = await seed(A, one, { admVersion: 1, prove: false });
    const { summary, v } = await exportOne(store, s);
    expect(v.live).toBe(false);
    expect(summary.gated).toEqual({ parity_missing: 1 });
  });

  test("third review: the export and the drain exclude each other, in both modes, both directions", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await grantAuthority(store);
    const s = await stageInBoth(store, one);
    const T0 = 1_893_542_400_000;
    const drainRun = (dryRun: boolean) => drainBufferedBatches({ store, keyRoot: ROOT, orgs: [A.orgId], dryRun, sleep: async () => {}, now: () => new Date(T0),
      decompress: (b) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: BUFFER_STAGE_MAX_BYTES })) });
    // A live drain lease: the export refuses in both modes and writes nothing.
    const drainLease = await acquireDrainLock(store, ROOT, { holder: "drain-other", ttlMs: 60_000, now: () => T0 });
    await expect(run(store, { dryRun: true })).rejects.toThrow("drain_peer_locked");
    await expect(run(store)).rejects.toThrow("drain_peer_locked");
    expect(await exists(store, s.key + ACCEPTED_SUFFIX)).toBe(false);
    // The refused export expired its own lease in place: it does not block anyone.
    expect(JSON.parse(await readText(store, exportLockKey(ROOT))).expiresAtMs).toBe(0);
    await drainLease.release();
    expect((await run(store)).written).toBe(1);
    // A live export lease: the drain refuses in both modes and writes nothing.
    const exportLease = await acquireDrainLock(store, ROOT, { holder: "export-other", ttlMs: 60_000, now: () => T0, key: exportLockKey(ROOT) });
    await expect(drainRun(true)).rejects.toThrow("drain_peer_locked");
    await expect(drainRun(false)).rejects.toThrow("drain_peer_locked");
    expect(await exists(store, s.key + ".drained.json")).toBe(false);
    await exportLease.release();
    expect((await drainRun(false)).objects.drained).toBe(1);
  });

  test("finding 5: with the claim-sessions reader gate off, the export refuses before any write", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await seed(A, one);
    await db.exec("UPDATE sessions.ingest_claim_sessions_policy SET read_enabled = false");
    const before = await allKeys(store);
    await expect(run(store)).rejects.toThrow("export_claim_sessions_gate_off");
    expect((await allKeys(store)).filter((k) => !k.startsWith(exportLockKey(ROOT)))).toEqual(before.filter((k) => !k.startsWith(exportLockKey(ROOT))));
    expect(await exists(store, acceptedCompleteKey(ROOT, A.orgId))).toBe(false);
  });

  test("finding 6: the S3 fence is read BEFORE the SQL snapshot: a disable and re-enable right after it is caught", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await grantAuthority(store);
    const s = await stageInBoth(store, one);
    // Right after the verdict snapshot, a disable then re-enable lands: S3 bumps the session's epoch and drops the
    // tombstone (SQL moves too, but the snapshot already said live).
    let landed = false;
    const sql: ExportSql = {
      async query(text, params) {
        const rows = (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
        if (!landed && text.includes("judged AS")) {
          landed = true;
          await s3LedgerObjects(store, ROOT).editFence(s3LedgerKeys(ROOT, A).fence, (f) => {
            applyFenceChange(f, { deletions: [{ originId: ORIGIN, sessions: [["claude", "s1"]] }] });
            f.deleted[ORIGIN] = (f.deleted[ORIGIN] ?? []).filter(([src, id]) => !(src === "claude" && id === "s1")); // the re-enable
            return { next: f, result: undefined };
          });
        }
        return { rows };
      },
    };
    await exportAcceptedStages({ sql, store, keyRoot: ROOT, dryRun: false, nowMs: () => 1_893_542_400_000 });
    expect(landed).toBe(true);
    expect((await verdict(store, s.key))!.fence!.epochs[sessionKeyHash("claude", "s1")]).toBe(0); // the pre-control view
    const drained = await drain(store);
    expect(drained.objects).toMatchObject({ drained: 0, fence_moved_since_export: 1 });
  });

  test("finding 7: a stage that left the candidate set gets a create-only superseded record the drain honours", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await grantAuthority(store);
    const s = await stageInBoth(store, one);
    const keep = await stageInBoth(store, [{ source: "claude", session: "s2", records: [{ id: "b", rev: 1 }] }]);
    expect(await run(store)).toMatchObject({ live: 2 });
    expect((await verdict(store, s.key))!.live).toBe(true);
    // The stage is no longer a candidate (its outbox row is gone), but its live sidecar remains from the first export.
    await db.exec("SET session_replication_role = replica");
    await db.query("DELETE FROM sessions.ingest_buffer_outbox WHERE active_stage_token = (SELECT stage_token FROM sessions.ingest_stage_intents WHERE stage_key = $1)", [s.key]);
    await db.exec("SET session_replication_role = origin");
    const dry = await run(store, { dryRun: true });
    expect(dry).toMatchObject({ would_supersede: 1, superseded: 0 });
    const rerun = await run(store);
    expect(rerun).toMatchObject({ rows: 1, superseded: 1 });
    const record = JSON.parse(await readText(store, s.key + SUPERSEDED_SUFFIX));
    expect(record).toEqual({ v: 1, kind: "buffered-superseded", stage_sha256: s.sha256 });
    expect(await exists(store, keep.key + SUPERSEDED_SUFFIX)).toBe(false);
    // A third run changes nothing (the record is create-only and already there).
    expect(await run(store)).toMatchObject({ superseded: 0 });
    const drained = await drain(store);
    expect(drained.objects).toMatchObject({ drained: 1, stage_superseded: 1 });
    expect(await exists(store, s.key + ".drained.json")).toBe(false);
  });

  test("CLI: the mode is never implied and --execute needs the KMS key", () => {
    expect(() => parseExportArgs(["--bucket", "my-bucket"])).toThrow("exactly one of");
    expect(() => parseExportArgs(["--bucket", "my-bucket", "--execute"])).toThrow("--kms-key-arn");
    expect(() => parseExportArgs(["--bucket", "my-bucket", "--dry-run", "--org", "../x"])).toThrow("--org");
    expect(parseExportArgs(["--dry-run", "--bucket", "my-bucket"])).toEqual({ mode: "dry_run", bucket: "my-bucket", region: "us-east-1", orgs: [], pageSize: 1_000, concurrency: 8, statementTimeoutMs: 30_000,
      noHeadParityOrgs: [], noHeadParityMaxAgeSeconds: null });
  });

  test("lander P2-1: a rerun that fails for an org revokes its completion; the drain refuses the org until a clean export", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await stageInBoth(store, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    expect((await run(store)).orgs.complete).toBe(1);
    const s2 = await stageInBoth(store, [{ source: "claude", session: "s2", records: [{ id: "b", rev: 1 }] }]);
    // The rerun cannot write the new stage's sidecar: the org ends incomplete.
    const failing = new Proxy(store, {
      get(target, prop) {
        if (prop === "put") return async (...args: Parameters<ObjectStore["put"]>) => {
          if (String(args[0]) === s2.key + ACCEPTED_SUFFIX) throw new Error("injected");
          return target.put(...args);
        };
        const v = (target as unknown as Record<PropertyKey, unknown>)[prop];
        return typeof v === "function" ? (v as (...x: unknown[]) => unknown).bind(target) : v;
      },
    });
    const partial = await run(failing);
    expect(partial.orgs.incomplete).toBe(1);
    expect(parseAcceptedComplete(await readText(store, acceptedCompleteKey(ROOT, A.orgId)))).toBeNull();
    const drain = () => drainBufferedBatches({ store, keyRoot: ROOT, orgs: [A.orgId], dryRun: true, sleep: async () => {},
      decompress: (b) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: BUFFER_STAGE_MAX_BYTES })) });
    const refused = await drain();
    expect(refused.objects.stage_export_missing).toBe(2);
    expect(refused.objects.would_drain).toBe(0);
    // A clean export reopens it.
    // P3-3: the revocation the failed run left still counts as an earlier completion (renewed, not new).
    expect((await run(store)).orgs).toMatchObject({ incomplete: 0, complete: 0, already_complete: 1 });
    expect(parseAcceptedComplete(await readText(store, acceptedCompleteKey(ROOT, A.orgId)))).toMatchObject({ stages: 2 });
    expect((await drain()).objects.would_drain).toBe(2);
  });

  test("lander P3-2: an org with a completion but no stage intent left is revoked, superseded and renewed too", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await stageInBoth(store, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    expect((await run(store)).orgs.complete).toBe(1);
    expect(parseAcceptedMarker(await readText(store, s.key + ACCEPTED_SUFFIX))).toMatchObject({ live: true });
    // SQL loses every stage intent of the org (an erased user): it is not in ORGS any more.
    await db.exec("DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.ingest_stage_intents");
    for (const scope of [{}, { orgs: [A.orgId] }] as Partial<ExportOptions>[]) {
      const summary = await run(store, scope);
      expect(summary.orgs).toMatchObject({ incomplete: 0, already_complete: 1 });
      // Its live sidecar is superseded, so the drain never writes the stage on the old verdict.
      expect(await exists(store, s.key + SUPERSEDED_SUFFIX)).toBe(true);
      expect(parseAcceptedComplete(await readText(store, acceptedCompleteKey(ROOT, A.orgId)))).toMatchObject({ stages: 0 });
    }
  });
});

test("scoped export SQL: no generic \"$1 IS NULL OR\" branch, unscoped text unchanged", () => {
  expect(CANDIDATE_KEYS).toContain("($1::text[] IS NULL OR o.org_id = ANY($1::text[]))");
  expect(scopedExportSql(CANDIDATE_KEYS, false)).toBe(CANDIDATE_KEYS);
  const scoped = scopedExportSql(CANDIDATE_KEYS, true);
  expect(scoped).not.toContain("IS NULL OR");
  expect(scoped).toContain("o.org_id = ANY($1::text[])");
  const orgs = "WHERE ($1::text[] IS NULL OR org_id = ANY($1::text[]))";
  expect(scopedExportSql(orgs, true)).toBe("WHERE org_id = ANY($1::text[])");
});

// ---- Path B (0005 step 0b): a listed org's absent head proven by a fresh no_head parity row, without the authority ----

describe("Path B: no-head parity, per listed org, default off", () => {
  const one = [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }];
  const SCOPE = [A.orgId, C.orgId];
  const pathB = (orgs: string[] = [A.orgId], maxAgeSeconds = 3600): Partial<ExportOptions> => ({ orgs: SCOPE, noHeadParity: { orgs, maxAgeSeconds } });
  const exportB = async (store: ObjectStore, s: Seeded, over: Partial<ExportOptions> = pathB()) => {
    const summary = await run(store, over);
    return { summary, v: (await verdict(store, s.key))! };
  };
  const asReplica = async (fn: () => Promise<unknown>) => {
    await db.exec("SET session_replication_role = replica");
    try { await fn(); } finally { await db.exec("SET session_replication_role = origin"); }
  };
  const ageParity = (interval: string) => asReplica(() => db.query(`UPDATE sessions.owner_buffered_parity SET written_at = clock_timestamp() - interval '${interval}'`));
  const proofKey = (s: Seeded) => acceptedProofKey(ROOT, A.orgId, s.key);
  /** Every object of the store with its bytes (versions differ across stores; contents must not). */
  async function contents(store: ObjectStore): Promise<Record<string, string>> {
    const out: Record<string, string> = {};
    for (const k of await allKeys(store)) {
      const key = k.slice(0, k.lastIndexOf("@"));
      if (!key.endsWith("/.drain/export-lock.json")) out[key] = await readText(store, key);
    }
    return out;
  }
  const OLD_SUMMARY_KEYS = ["mode", "rows", "live", "not_live", "fence_absent", "written", "updated", "already", "would_write", "invalid", "failed",
    "failed_codes", "gated", "fence_late", "superseded", "would_supersede", "orgs"];

  test("off (unset), or on for another org only: the verdicts, the objects and the summary are byte-identical", async () => {
    // Every absent-head case the gate distinguishes, each under three authorities.
    const arrangements: [string, () => Promise<void>][] = [
      ["proven no_head", async () => {}],
      ["a receipt", async () => {
        await asReplica(() => db.query(`INSERT INTO sessions.ingest_control_receipts (org_id, workspace_id, user_id, epoch, version, digest, kind, result, schema_generation) VALUES ($1,$2,$3,$4,1,$5,'selection','{}',$6)`, [A.orgId, A.workspaceId, A.userId, POLICY_EPOCH, hex("d"), GEN]));
        await prove(A);
      }],
      ["no parity row", () => asReplica(() => db.exec("DELETE FROM sessions.owner_buffered_parity"))],
      ["an old parity row", () => ageParity("1 day")],
    ];
    const OFF: Partial<ExportOptions> = { orgs: SCOPE }, ON_OTHER: Partial<ExportOptions> = { orgs: SCOPE, noHeadParity: { orgs: [C.orgId], maxAgeSeconds: 3600 } };
    for (const authority of ["active", null, "fenced"] as const) {
      for (const [name, arrange] of arrangements) {
        // One state, one store: a first run off writes the verdicts; then on (for another org) and off again must
        // leave every object's bytes as they were and report the same counts.
        const store = scratch();
        await backfillFence(store, A);
        await seed(A, one);
        await arrange();
        await setAuthority(authority);
        const first = await run(store, OFF);
        expect(Object.keys(first)).toEqual(OLD_SUMMARY_KEYS);
        const before = await contents(store);
        const on = await run(store, ON_OTHER);
        expect(on.no_head_parity).toEqual({ live: 0, proofs: 0, would_proof: 0, proofs_existing: 0 });
        const afterOn = await contents(store);
        const off = await run(store, OFF);
        expect(Object.keys(off)).toEqual(OLD_SUMMARY_KEYS);
        const { no_head_parity: _, ...onRest } = on;
        expect([authority, name, onRest]).toEqual([authority, name, off]);
        expect([authority, name, afterOn]).toEqual([authority, name, before]);
        expect([authority, name, await contents(store)]).toEqual([authority, name, before]);
        expect(Object.keys(before).some((k) => k.includes("accepted-proofs"))).toBe(false);
        await db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_control_receipts; DELETE FROM sessions.owner_buffered_parity;
          DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;`);
        await setAuthority("active");
      }
    }
  });

  test("positive: listed org, zero receipts, fresh no_head parity, no authority: live, the drain's own sidecar, and a proof record", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await grantAuthority(store);
    const s = await stageInBoth(store, one);
    await setAuthority(null);
    const { summary, v } = await exportB(store, s);
    expect(summary).toMatchObject({ live: 1, not_live: 0, failed: 0, gated: {}, no_head_parity: { live: 1, proofs: 1, would_proof: 0, proofs_existing: 0 } });
    expect(v).toMatchObject({ v: 2, live: true, kept: [[0]] });
    // The sidecar is the unchanged six-key v2 marker the drain parses; the proof lives beside it.
    expect(Object.keys(JSON.parse(await readText(store, s.key + ACCEPTED_SUFFIX))).sort()).toEqual(["fence", "kept", "kind", "live", "stage_sha256", "v"]);
    expect(JSON.parse(await readText(store, proofKey(s)))).toEqual({ v: 1, kind: "buffered-accepted-proof", proof: "no_head_parity", stage_sha256: s.sha256, max_age_seconds: 3600 });
    const text = JSON.stringify(summary);
    for (const needle of ["org-a", "ws-a", "user-1", s.sha256]) expect(text).not.toContain(needle);
    // The (unchanged) drain publishes it.
    expect((await drain(store)).objects).toMatchObject({ drained: 1, accepted_mismatch: 0 });
  });

  test("the proof record is create-only: a rerun keeps its bytes (proofs_existing), even with another max age", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    await setAuthority(null);
    expect((await run(store, pathB())).no_head_parity).toEqual({ live: 1, proofs: 1, would_proof: 0, proofs_existing: 0 });
    const bytes = await readText(store, proofKey(s));
    const version = (await store.head(objectKey(proofKey(s))))!.version;
    for (const age of [3600, 1800]) {
      const again = await run(store, pathB([A.orgId], age));
      expect(again).toMatchObject({ live: 1, already: 1, written: 0, updated: 0, failed: 0, no_head_parity: { live: 1, proofs: 0, would_proof: 0, proofs_existing: 1 } });
      expect(await readText(store, proofKey(s))).toBe(bytes);
      expect((await store.head(objectKey(proofKey(s))))!.version).toEqual(version);
    }
    // A dry run sees the same record.
    expect((await run(store, { ...pathB(), dryRun: true })).no_head_parity).toEqual({ live: 1, proofs: 0, would_proof: 0, proofs_existing: 1 });
  });

  test("a proof record already there naming other bytes, or not parsing, fails the stage (no sidecar, org incomplete)", async () => {
    for (const planted of [JSON.stringify({ v: 1, kind: "buffered-accepted-proof", proof: "no_head_parity", stage_sha256: hex("e"), max_age_seconds: 3600 }), "not json"]) {
      const store = scratch();
      await backfillFence(store, A);
      const s = await seed(A, one);
      await setAuthority(null);
      await store.put(objectKey(proofKey(s)), enc.encode(planted), { contentType: "application/json" });
      for (const dryRun of [true, false]) {
        const summary = await run(store, { ...pathB(), dryRun });
        expect(summary).toMatchObject({ failed: 1, failed_codes: { export_proof_mismatch: 1 }, written: 0, would_write: 0, orgs: { incomplete: 1 }, no_head_parity: { proofs: 0, proofs_existing: 0 } });
      }
      expect(await exists(store, s.key + ACCEPTED_SUFFIX)).toBe(false);
      expect(await readText(store, proofKey(s))).toBe(planted);
      await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.owner_buffered_parity; SET session_replication_role = origin;");
      await setAuthority("active");
    }
  });

  test("failed_codes: an unreadable fence counts its cause (codes only), sums to failed, org incomplete", async () => {
    const inner = scratch();
    await backfillFence(inner, A);
    const s = await seed(A, one);
    const store = new Proxy(inner, {
      get(target, prop) {
        if (prop === "getObject") return async (key: unknown, ...rest: unknown[]) => {
          if (String(key).endsWith("upload-fences.json")) throw new ObjectStoreError("transient", "fs", "injected 503", { status: 503 });
          return (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
        };
        const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
        return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      },
    });
    const summary = await run(store, {});
    expect(summary.failed).toBe(1);
    const codes = Object.entries(summary.failed_codes);
    expect(codes).toHaveLength(1);
    expect(codes[0]![0]).toMatch(/^fence_[a-z0-9_]+$/);
    expect(codes[0]![0]).not.toBe("fence_internal");
    expect(codes[0]![1]).toBe(1);
    expect(summary.orgs.incomplete).toBe(1);
    expect(await exists(inner, s.key + ACCEPTED_SUFFIX)).toBe(false);
  });

  test("transient store errors are retried (bounded): reads, and a write whose first attempt landed, end clean", async () => {
    const inner = scratch();
    await backfillFence(inner, A);
    const s = await seed(A, one);
    const seen = new Set<string>();
    const pauses: number[] = [];
    const flaky = new Proxy(inner, {
      get(target, prop) {
        const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
        if (typeof value !== "function") return value;
        const fn = (value as (...a: unknown[]) => Promise<unknown>).bind(target);
        if (prop !== "getObject" && prop !== "put") return fn;
        return async (key: unknown, ...rest: unknown[]) => {
          const id = `${String(prop)}:${String(key)}`;
          if (String(key).includes("/.drain/")) return fn(key, ...rest); // the lease and lock keys: untouched
          if (seen.has(id)) return fn(key, ...rest);
          seen.add(id);
          // First call per key and method fails transiently; a put lands first (the ambiguous 5xx).
          if (prop === "put") await fn(key, ...rest);
          throw new ObjectStoreError("transient", "fs", "injected 503", { status: 503 });
        };
      },
    });
    const summary = await run(flaky, { sleep: async (ms: number) => { pauses.push(ms); } });
    expect(summary).toMatchObject({ failed: 0, failed_codes: {}, live: 1, written: 1, orgs: { complete: 1, incomplete: 0 } });
    expect(pauses.length).toBeGreaterThan(0);
    expect(pauses.every((ms) => ms === 250)).toBe(true);
    expect(parseAcceptedMarker(await readText(inner, s.key + ACCEPTED_SUFFIX))?.live).toBe(true);
  });

  test("the transient retry is bounded, and a non-transient code is never retried", async () => {
    for (const [code, attempts, calls] of [["transient", 3, 3], ["transient", undefined, 5], ["unauthorized", 5, 1]] as const) {
      const inner = scratch();
      await backfillFence(inner, A);
      await seed(A, one);
      let fenceReads = 0;
      const store = new Proxy(inner, {
        get(target, prop) {
          if (prop === "getObject") return async (key: unknown, ...rest: unknown[]) => {
            if (String(key).endsWith("upload-fences.json")) {
              fenceReads++;
              throw new ObjectStoreError(code, "fs", "injected");
            }
            return (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
          };
          const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
          return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
        },
      });
      const summary = await run(store, { sleep: async () => {}, ...(attempts === undefined ? {} : { transientAttempts: attempts }) });
      expect(fenceReads).toBe(calls);
      expect(summary.failed).toBe(1);
      expect(summary.failed_codes).toEqual({ [code === "transient" ? "fence_ledger_store_transient" : "fence_ledger_store_unauthorized"]: 1 });
      expect(summary.orgs.incomplete).toBe(1);
      await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;");
    }
  });

  test("a sidecar CAS that landed then failed transiently settles by read-back: same verdict counts, another fails", async () => {
    for (const landed of ["ours", "other"] as const) {
      const inner = scratch();
      await backfillFence(inner, A);
      const s = await seed(A, one);
      expect((await run(inner)).written).toBe(1);
      const sidecar = s.key + ACCEPTED_SUFFIX;
      const current = JSON.parse(await readText(inner, sidecar));
      // An earlier export's different verdict, so this run replaces it by CAS (ifMatch).
      await inner.put(objectKey(sidecar), enc.encode(JSON.stringify({ ...current, live: false, kept: [] })), { contentType: "application/json" });
      let first = true;
      const store = new Proxy(inner, {
        get(target, prop) {
          if (prop === "put") return async (key: unknown, body: Uint8Array, opts: unknown) => {
            if (first && String(key) === objectKey(sidecar)) {
              first = false;
              // The first attempt lands (ours), or another verdict lands in its place (other); then a 503.
              const bytes = landed === "ours" ? body : enc.encode(JSON.stringify({ ...current, kept: [] }));
              await target.put(key as never, bytes, { contentType: "application/json" });
              throw new ObjectStoreError("transient", "fs", "injected 503", { status: 503 });
            }
            return (target.put as (...a: unknown[]) => unknown).call(target, key, body, opts);
          };
          const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
          return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
        },
      });
      const summary = await run(store, { sleep: async () => {} });
      if (landed === "ours") {
        expect(summary).toMatchObject({ updated: 1, failed: 0, failed_codes: {}, orgs: { already_complete: 1, incomplete: 0 } });
        expect(JSON.parse(await readText(inner, sidecar))).toEqual(current);
      } else {
        expect(summary).toMatchObject({ updated: 0, failed: 1, failed_codes: { store_precondition_failed: 1 }, orgs: { incomplete: 1 } });
      }
      await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;");
    }
  });

  test("transientAttempts outside 1..10 refuses", async () => {
    for (const bad of [0, 11, 1.5]) await expect(run(scratch(), { transientAttempts: bad })).rejects.toThrow("export_transient_attempts_invalid");
  });

  test("failureCode: closed codes only, never a message", () => {
    expect(failureCode(new ObjectStoreError("transient", "s3", "GET https://bucket/96bulls/org/key 503"))).toBe("store_transient");
    expect(failureCode(new Error("export_proof_mismatch"))).toBe("export_proof_mismatch");
    expect(failureCode(new Error("connect ECONNRESET 10.0.0.1:443"))).toBe("internal");
    expect(failureCode(Object.assign(new Error("Some message with /a/key"), { code: "ledger_fence_invalid" }))).toBe("ledger_fence_invalid");
    expect(failureCode("x")).toBe("internal");
    expect(failureCode(null)).toBe("internal");
  });

  test("a failed proof put leaves no sidecar, counts as failed and leaves the org incomplete", async () => {
    const inner = scratch();
    await backfillFence(inner, A);
    const s = await seed(A, one);
    await setAuthority(null);
    const store = new Proxy(inner, {
      get(target, prop) {
        if (prop === "put") return async (key: unknown, ...rest: unknown[]) => {
          if (String(key).includes("/.drain/accepted-proofs/")) throw new Error("injected_put_failure");
          return (target.put as (...a: unknown[]) => unknown).call(target, key, ...rest);
        };
        const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
        return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      },
    });
    const summary = await run(store, pathB());
    expect(summary).toMatchObject({ failed: 1, failed_codes: { injected_put_failure: 1 }, written: 0, orgs: { incomplete: 1, complete: 0 }, no_head_parity: { proofs: 0, proofs_existing: 0 } });
    expect(await exists(inner, s.key + ACCEPTED_SUFFIX)).toBe(false);
    expect(await exists(inner, proofKey(s))).toBe(false);
  });

  test("the lease lost before the proof put: no proof, no sidecar, failed", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    await setAuthority(null);
    // The clock jumps past the lease's safe window as soon as the verdict page has been read.
    let late = false;
    const log: string[] = [];
    const sql: ExportSql = { async query(text, params) {
      const out = await recordingSql(log).query(text, params);
      if (text.includes("WITH pol AS MATERIALIZED")) late = true;
      return out;
    } };
    const summary = await exportAcceptedStages({ sql, store, keyRoot: ROOT, dryRun: false, ...pathB(), lockTtlMs: 60_000,
      nowMs: () => 1_893_542_400_000 + (late ? 3_600_000 : 0) });
    expect(summary).toMatchObject({ failed: 1, failed_codes: { export_lock_lost: 1 }, written: 0, orgs: { complete: 0 }, no_head_parity: { proofs: 0, proofs_existing: 0 } });
    expect(await exists(store, proofKey(s))).toBe(false);
    expect(await exists(store, s.key + ACCEPTED_SUFFIX)).toBe(false);
  });

  test("a listed org does not bypass the other gates: policy_invalid, head_pending", async () => {
    {
      const store = scratch();
      await backfillFence(store, A);
      const s = await seed(A, one);
      await setAuthority(null);
      await db.exec("UPDATE sessions.ingest_lazy_policy SET valid_until = now() - interval '1 second'");
      const { summary, v } = await exportB(store, s);
      expect([v.live, summary.gated]).toEqual([false, { policy_invalid: 1 }]);
      expect(await exists(store, proofKey(s))).toBe(false);
      await db.exec("UPDATE sessions.ingest_lazy_policy SET valid_until = now() + interval '1 day'");
      await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.owner_buffered_parity; SET session_replication_role = origin;");
    }
    {
      const store = scratch();
      await backfillFence(store, A);
      await putHead(A, { version: 1, digest: hex("d"), kind: "selection", pending: true });
      const s = await seed(A, one, { admVersion: 1 });
      await setAuthority(null);
      const { summary, v } = await exportB(store, s);
      expect([v.live, summary.gated]).toEqual([false, { head_pending: 1 }]);
      expect(await exists(store, proofKey(s))).toBe(false);
    }
  });

  test("an active authority on another epoch does not prove the head, so a listed org takes Path B (with a proof record)", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    await asReplica(() => db.query("UPDATE sessions.ingest_privacy_authority SET control_epoch = $1", [hex("9")]));
    expect((await run(store, { orgs: SCOPE })).gated).toEqual({ head_unproven: 1 }); // off: refused as before
    const { summary, v } = await exportB(store, s);
    expect(v.live).toBe(true);
    expect(summary.no_head_parity).toMatchObject({ live: 1, proofs: 1 });
    expect(await exists(store, proofKey(s))).toBe(true);
  });

  test("a mixed run: the listed org's no-head user goes live, an unlisted org's no-head user stays head_unproven", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const a = await seed(A, one);
    const c = await seed(C, one);
    await setAuthority(null);
    const summary = await run(store, pathB([A.orgId]));
    expect(summary).toMatchObject({ rows: 2, live: 1, not_live: 1, failed: 0, gated: { head_unproven: 1 }, no_head_parity: { live: 1, proofs: 1 } });
    expect((await verdict(store, a.key))!.live).toBe(true);
    expect((await verdict(store, c.key))!.live).toBe(false);
    expect(await exists(store, acceptedProofKey(ROOT, C.orgId, c.key))).toBe(false);
  });

  test("with an active authority the authority proves the head: live, no Path B proof record", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    const { summary, v } = await exportB(store, s);
    expect(v.live).toBe(true);
    expect(summary.no_head_parity).toEqual({ live: 0, proofs: 0, would_proof: 0, proofs_existing: 0 });
    expect(await exists(store, proofKey(s))).toBe(false);
  });

  test("negatives: org not listed, a receipt, no parity row, parity naming a head -> head_unproven; too old -> head_unproven_parity_stale", async () => {
    const cases: [string, () => Promise<void>, Partial<ExportOptions>, string][] = [
      ["org not listed", async () => {}, pathB([C.orgId]), "head_unproven"],
      ["one receipt on the policy epoch", async () => {
        await asReplica(() => db.query(`INSERT INTO sessions.ingest_control_receipts (org_id, workspace_id, user_id, epoch, version, digest, kind, result, schema_generation) VALUES ($1,$2,$3,$4,1,$5,'selection','{}',$6)`, [A.orgId, A.workspaceId, A.userId, POLICY_EPOCH, hex("d"), GEN]));
        await prove(A);
      }, pathB(), "head_unproven"],
      ["one receipt on another epoch", async () => {
        await asReplica(() => db.query(`INSERT INTO sessions.ingest_control_receipts (org_id, workspace_id, user_id, epoch, version, digest, kind, result, schema_generation) VALUES ($1,$2,$3,$4,1,$5,'selection','{}',$6)`, [A.orgId, A.workspaceId, A.userId, hex("9"), hex("d"), GEN]));
        await prove(A);
      }, pathB(), "head_unproven"],
      ["no parity row", () => asReplica(() => db.exec("DELETE FROM sessions.owner_buffered_parity")), pathB(), "head_unproven"],
      ["parity says a head existed", () => asReplica(() => db.query("UPDATE sessions.owner_buffered_parity SET no_head = false, head_epoch = $1, head_version = 1, head_digest = $2, head_kind = 'selection'", [POLICY_EPOCH, hex("d")])), pathB(), "head_unproven"],
      ["parity older than the max age", () => ageParity("2 hours"), pathB([A.orgId], 3600), "head_unproven_parity_stale"],
      ["parity written in the future", () => ageParity("-1 hour"), pathB(), "head_unproven_parity_stale"],
    ];
    for (const [name, arrange, over, reason] of cases) {
      const store = scratch();
      await backfillFence(store, A);
      const s = await seed(A, one);
      await setAuthority(null);
      expect([name, (await exportB(store, s)).v.live]).toEqual([name, true]); // Path B holds before the arrangement
      await arrange();
      const { summary, v } = await exportB(store, s, over);
      expect([name, v.live, summary.gated]).toEqual([name, false, { [reason]: 1 }]);
      expect([name, summary.no_head_parity]).toEqual([name, { live: 0, proofs: 0, would_proof: 0, proofs_existing: 0 }]);
      await db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_control_receipts; DELETE FROM sessions.owner_buffered_parity;
        DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;`);
      await setAuthority("active");
    }
  });

  test("negatives: a fenced authority still wins (privacy_fenced); a deletion after the parity census is parity_mismatch (digests recomputed now)", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    await setAuthority("fenced");
    expect(await exportB(store, s)).toMatchObject({ v: { live: false }, summary: { gated: { privacy_fenced: 1 } } });
    await setAuthority(null);
    expect((await exportB(store, s)).v.live).toBe(true);
    // A deletion of another session after the census: the parity row is still no_head and fresh, its digest is stale.
    await db.query("INSERT INTO sessions.upload_deletions (org_id, workspace_id, user_id, origin_id, source, session_id) VALUES ($1,$2,$3,$4,'claude','other')", [A.orgId, A.workspaceId, A.userId, ORIGIN]);
    const after = await exportB(store, s);
    expect(after.v.live).toBe(false);
    expect(after.summary.gated).toEqual({ parity_mismatch: 1 });
    // A reset after the census too.
    await prove(A);
    expect((await exportB(store, s)).v.live).toBe(true);
    await db.query("INSERT INTO sessions.upload_resets (org_id, workspace_id, user_id, request_id, reset_at) VALUES ($1,$2,$3,'req-9', now() - interval '1 day')", [A.orgId, A.workspaceId, A.userId]);
    expect((await exportB(store, s)).summary.gated).toMatchObject({ parity_mismatch: 1 });
  });

  test("a dry run writes no proof (it cannot forge one); an execute re-checks the parity age at its own verdict", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, one);
    await setAuthority(null);
    const dry = await run(store, { ...pathB(), dryRun: true });
    expect(dry).toMatchObject({ mode: "dry_run", live: 1, would_write: 1, no_head_parity: { live: 1, proofs: 0, would_proof: 1, proofs_existing: 0 } });
    expect(await exists(store, proofKey(s))).toBe(false);
    expect(await exists(store, s.key + ACCEPTED_SUFFIX)).toBe(false);
    // The parity row ages past the max between the dry run and the execute: the execute refuses it.
    await ageParity("2 hours");
    const { summary, v } = await exportB(store, s, pathB([A.orgId], 3600));
    expect(v.live).toBe(false);
    expect(summary.gated).toEqual({ head_unproven_parity_stale: 1 });
    expect(await exists(store, proofKey(s))).toBe(false);
  });

  test("options: the list must be non-empty, inside the run's --org scope, and the age bounded", async () => {
    const store = scratch();
    for (const [over, err] of [
      [{ noHeadParity: { orgs: [A.orgId], maxAgeSeconds: 3600 } }, "export_no_head_parity_outside_scope"],
      [{ orgs: [C.orgId], noHeadParity: { orgs: [A.orgId], maxAgeSeconds: 3600 } }, "export_no_head_parity_outside_scope"],
      [{ orgs: SCOPE, noHeadParity: { orgs: [], maxAgeSeconds: 3600 } }, "export_no_head_parity_orgs_invalid"],
      [{ orgs: SCOPE, noHeadParity: { orgs: [A.orgId], maxAgeSeconds: 0 } }, "export_no_head_parity_max_age_invalid"],
      [{ orgs: SCOPE, noHeadParity: { orgs: [A.orgId], maxAgeSeconds: NO_HEAD_PARITY_MAX_AGE_SECONDS + 1 } }, "export_no_head_parity_max_age_invalid"],
    ] as [Partial<ExportOptions>, string][])
      await expect(run(store, over)).rejects.toThrow(err);
  });

  test("CLI: Path B flags (lowercase UUIDs inside --org, the age required with them and bounded), or the list on stdin, never both", () => {
    const O1 = "11111111-2222-4333-8444-555555555555", O2 = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
    const base = ["--dry-run", "--bucket", "my-bucket", "--org", O1, "--org", O2];
    expect(parseExportArgs(base)).toMatchObject({ noHeadParityOrgs: [], noHeadParityMaxAgeSeconds: null });
    expect(parseExportArgs([...base, "--no-head-parity-org", O1, "--no-head-parity-max-age", "PT1H30M"])).toMatchObject({ noHeadParityOrgs: [O1], noHeadParityMaxAgeSeconds: 5400 });
    expect(parseExportArgs([...base, "--no-head-parity-max-age", "3600"]).noHeadParityMaxAgeSeconds).toBe(3600);
    expect(parseMaxAge("PT6H")).toBe(21_600);
    for (const bad of ["0", "21601", "PT7H", "PT", "1h", "-5", "P1D"])
      expect(() => parseExportArgs([...base, "--no-head-parity-max-age", bad])).toThrow("--no-head-parity-max-age");
    expect(() => parseExportArgs([...base, "--no-head-parity-org", O2.toUpperCase()])).toThrow("lowercase");
    expect(() => parseExportArgs(["--dry-run", "--bucket", "my-bucket", "--org", O2, "--no-head-parity-org", O1])).toThrow("also be given as --org");
    const args = parseExportArgs(base);
    expect(resolveNoHeadParity(args, undefined)).toBeNull();
    expect(() => resolveNoHeadParity({ ...args, noHeadParityMaxAgeSeconds: 60 }, undefined)).toThrow("no_head_parity_max_age_without_orgs");
    expect(() => resolveNoHeadParity(args, [O1])).toThrow("no_head_parity_max_age_required");
    expect(resolveNoHeadParity({ ...args, noHeadParityMaxAgeSeconds: 60 }, [O2, O1])).toEqual({ orgs: [O1, O2], maxAgeSeconds: 60 });
    expect(() => resolveNoHeadParity({ ...args, noHeadParityMaxAgeSeconds: 60 }, ["33333333-2222-4333-8444-555555555555"])).toThrow("no_head_parity_outside_scope");
    expect(() => resolveNoHeadParity({ ...args, noHeadParityOrgs: [O1], noHeadParityMaxAgeSeconds: 60 }, [O1])).toThrow("no_head_parity_orgs_twice");
    expect(() => resolveNoHeadParity({ ...args, noHeadParityMaxAgeSeconds: 60 }, "x")).toThrow("no_head_parity_orgs_invalid");
  });
});

// ---- the hold pre-flight (final-catchup-receipt.md section 5c; lander e69236c58794; contract agreed with tooling) ----
describe("holdPreflight: the advisory read-only scan before _install", () => {
  const one = (session: string) => [{ source: "claude", session, records: [{ id: `r-${session}`, rev: 1 }] }];
  /** 062340's coverage function, stood in on this schema (it ends at 047020): started (a time) or not (NULL). */
  async function coverage(started: boolean | "absent") {
    await db.exec("DROP FUNCTION IF EXISTS sessions.ingest_org_erasure_history_coverage_start()");
    if (started !== "absent")
      await db.exec(`CREATE FUNCTION sessions.ingest_org_erasure_history_coverage_start() RETURNS timestamptz LANGUAGE sql STABLE AS $$ SELECT ${started ? "now()" : "NULL::timestamptz"} $$`);
  }
  afterEach(async () => { await db.exec("DROP FUNCTION IF EXISTS sessions.ingest_org_erasure_history_coverage_start()"); });
  /** The dedicated-session shape the tool passes, recording every statement. */
  const session = (log: string[] = []): HoldPreflightInput["sql"] => async (text, params) => {
    log.push(text.trim().split(/\s+/).join(" "));
    return (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
  };
  const pre = (store: ObjectStore, over: Partial<HoldPreflightInput> = {}) => holdPreflight({ org: A.orgId, sql: session(), store, keyRoot: ROOT, ...over });
  const putMarker = (store: ObjectStore, key: string, body: unknown) =>
    store.put(objectKey(key + ".drained.json"), enc.encode(typeof body === "string" ? body : JSON.stringify(body)), {});
  /** Every write the pre-flight attempts fails the test. */
  const readOnly = (store: ObjectStore): ObjectStore => new Proxy(store, {
    get(t, prop) {
      if (prop === "put" || prop === "delete" || prop === "deleteVersion") return async () => { throw new Error("preflight_wrote"); };
      const v = Reflect.get(t, prop);
      return typeof v === "function" ? v.bind(t) : v;
    },
  });

  test("pass: an intact undrained stage and a REALLY drained stage (export then drain); counts only; one read-only transaction; nothing written", async () => {
    await coverage(true);
    const store = scratch();
    await backfillFence(store, A);
    await grantAuthority(store);
    const drainedStage = await stageInBoth(store, one("s1"));
    await run(store);
    expect((await drain(store)).objects).toMatchObject({ drained: 1 });
    const undrained = await stageInBoth(store, one("s2")); // acknowledged after the drain: intact, no marker yet
    const log: string[] = [];
    const r = await holdPreflight({ org: A.orgId, sql: session(log), store: readOnly(store), keyRoot: ROOT });
    expect(r).toEqual({ ok: true, counts: { acknowledged: 2, drained: 1, undrained: 1 } });
    expect(log[0]).toBe("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    expect(log.at(-1)).toBe("ROLLBACK");
    expect(log.filter((l) => l.startsWith("BEGIN"))).toHaveLength(1); // ONE snapshot for every SQL input
    // Counts only: no org, key or hash in the result.
    const text = JSON.stringify(r);
    for (const needle of [A.orgId, A.workspaceId, A.userId, drainedStage.key, undrained.key, drainedStage.sha256]) expect(text).not.toContain(needle);
  });

  test("preflight_erase_refusal: a stage whose object is gone, a redaction barrier, other bytes, or a marker that is not a valid buffered-drained one", async () => {
    await coverage(true);
    for (const breakIt of [
      (st: ObjectStore, s: { key: string }) => st.delete(objectKey(s.key)), // gone, no marker
      (st: ObjectStore, s: { key: string }) => st.put(objectKey(s.key), enc.encode(JSON.stringify({ kind: "buffered-redaction" })), {}), // a redaction barrier
      (st: ObjectStore, s: { key: string }) => putMarker(st, s.key, { v: 1, kind: "buffered-erased", outcome: "drained", staged_sha256: hex("9") }), // a foreign marker
      (st: ObjectStore, s: { key: string; sha256: string }) => putMarker(st, s.key, { v: 1, kind: "buffered-drained", outcome: "drained", staged_sha256: hex("9") }), // wrong sha
      (st: ObjectStore, s: { key: string; sha256: string }) => putMarker(st, s.key, { v: 1, kind: "buffered-drained", outcome: "already_drained", staged_sha256: s.sha256 }), // not an outcome
      (st: ObjectStore, s: { key: string }) => putMarker(st, s.key, "not json"),
    ]) {
      const store = scratch();
      const ok = await stageInBoth(store, one("s-ok"));
      const bad = await stageInBoth(store, one("s-bad"));
      await breakIt(store, bad);
      const r = await pre(readOnly(store));
      expect(r).toEqual({ ok: false, code: "preflight_erase_refusal", counts: { acknowledged: 2, drained: 0, undrained: 1 } });
      void ok;
      await db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.ingest_lazy_ack_decisions;
        DELETE FROM sessions.ingest_lazy_native_slots; DELETE FROM sessions.ingest_receipt_seats; DELETE FROM sessions.ingest_stage_intents;
        DELETE FROM sessions.ingest_claim_attempts; DELETE FROM sessions.ingest_batches; DELETE FROM sessions.ingest_claim_sessions;
        DELETE FROM sessions.owner_buffered_parity; SET session_replication_role = origin;`);
    }
  });

  test("valid hand-written markers for drained, settled and pre_reset all count as drained (the drain's own marker shape)", async () => {
    await coverage(true);
    const store = scratch();
    for (const [i, outcome] of ["drained", "settled", "pre_reset"].entries()) {
      const s = await stageInBoth(store, one(`s${i}`));
      await putMarker(store, s.key, { v: 1, kind: "buffered-drained", outcome, at: "2030-01-02T00:00:00.000Z", staged_sha256: s.sha256 });
    }
    expect(await pre(readOnly(store))).toEqual({ ok: true, counts: { acknowledged: 3, drained: 3, undrained: 0 } });
  });

  test("REGRESSION (lander 9c1a385b93d2): a RETAINED valid marker does not save a stage whose object is gone or changed", async () => {
    await coverage(true);
    for (const breakIt of [
      (st: ObjectStore, s: { key: string }) => st.delete(objectKey(s.key)), // marker retained, object deleted
      (st: ObjectStore, s: { key: string }) => st.put(objectKey(s.key), enc.encode("other bytes"), {}), // marker retained, object replaced
      (st: ObjectStore, s: { key: string }) => st.put(objectKey(s.key), enc.encode(JSON.stringify({ kind: "buffered-redaction" })), {}), // a redaction barrier
    ]) {
      const store = scratch();
      const s = await stageInBoth(store, one("s1"));
      await putMarker(store, s.key, { v: 1, kind: "buffered-drained", outcome: "drained", at: "2030-01-02T00:00:00.000Z", staged_sha256: s.sha256 });
      expect(await pre(store)).toEqual({ ok: true, counts: { acknowledged: 1, drained: 1, undrained: 0 } }); // the control
      await breakIt(store, s);
      expect(await pre(readOnly(store))).toEqual({ ok: false, code: "preflight_erase_refusal", counts: { acknowledged: 1, drained: 0, undrained: 0 } });
      await db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.ingest_lazy_ack_decisions;
        DELETE FROM sessions.ingest_lazy_native_slots; DELETE FROM sessions.ingest_receipt_seats; DELETE FROM sessions.ingest_stage_intents;
        DELETE FROM sessions.ingest_claim_attempts; DELETE FROM sessions.ingest_batches; DELETE FROM sessions.ingest_claim_sessions;
        DELETE FROM sessions.owner_buffered_parity; SET session_replication_role = origin;`);
    }
  });

  test("a ROLLBACK that fails is unavailable (the session's state is unconfirmed; the caller discards it)", async () => {
    await coverage(true);
    const store = scratch();
    await stageInBoth(store, one("s1"));
    const noRollback: HoldPreflightInput["sql"] = async (text, params) => {
      if (text.trim() === "ROLLBACK") { await db.query("ROLLBACK"); throw new Error("connection reset during ROLLBACK"); }
      return (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
    };
    expect(await pre(store, { sql: noRollback })).toEqual({ ok: false, code: "preflight_evidence_unavailable", counts: null });
    expect(await pre(store)).toEqual({ ok: true, counts: { acknowledged: 1, drained: 0, undrained: 1 } }); // the control
  });

  test("preflight_erase_history_uncovered: coverage not started, read in the same snapshot (and an absent function is unavailable evidence)", async () => {
    const store = scratch();
    await stageInBoth(store, one("s1"));
    await coverage(false);
    expect(await pre(store)).toEqual({ ok: false, code: "preflight_erase_history_uncovered", counts: { acknowledged: 1, drained: 0, undrained: 1 } });
    await coverage("absent");
    expect(await pre(store)).toEqual({ ok: false, code: "preflight_evidence_unavailable", counts: null });
  });

  test("an org with no acknowledged stage passes with zero counts; another org's stages are not counted", async () => {
    await coverage(true);
    const store = scratch();
    await stageInBoth(store, one("s1")); // org A
    expect(await pre(store, { org: C.orgId })).toEqual({ ok: true, counts: { acknowledged: 0, drained: 0, undrained: 0 } });
  });

  test("fail closed: SQL failure, a non-read-only transaction, a store failure, an unbindable row, or invalid input are preflight_evidence_unavailable; it never throws", async () => {
    await coverage(true);
    const store = scratch();
    const s = await stageInBoth(store, one("s1"));
    const failing: HoldPreflightInput["sql"] = async () => { throw new Error("connection lost"); };
    expect(await pre(store, { sql: failing })).toEqual({ ok: false, code: "preflight_evidence_unavailable", counts: null });
    const writable: HoldPreflightInput["sql"] = async (text, params) =>
      text.startsWith("SHOW transaction_read_only") ? [{ transaction_read_only: "off" }] : (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
    expect(await pre(store, { sql: writable })).toEqual({ ok: false, code: "preflight_evidence_unavailable", counts: null });
    const broken = new Proxy(store, { get(t, prop) {
      if (prop === "getObject") return async () => { throw new ObjectStoreError("transient", "test", "throttled"); };
      const v = Reflect.get(t, prop); return typeof v === "function" ? v.bind(t) : v;
    } });
    expect(await pre(broken)).toEqual({ ok: false, code: "preflight_evidence_unavailable", counts: null });
    // A bad concurrency never yields a pass that examined nothing (checked while the stage is otherwise valid).
    expect(await pre(store)).toEqual({ ok: true, counts: { acknowledged: 1, drained: 0, undrained: 1 } });
    for (const concurrency of [Number.NaN, 0, 1.5, -1]) expect(await pre(store, { concurrency })).toEqual({ ok: false, code: "preflight_evidence_unavailable", counts: null });
    // A row whose stage key does not bind to its tenant: refused as evidence, never counted.
    await db.query("UPDATE sessions.ingest_stage_intents SET stage_key = $1 WHERE stage_key = $2", [s.key.replace("buffered-batches", "buffered-batchez"), s.key]);
    expect(await pre(store)).toEqual({ ok: false, code: "preflight_evidence_unavailable", counts: null });
    for (const bad of [{ org: "" }, { org: "../x" }, { keyRoot: "" }, { sql: undefined as never }])
      expect(await pre(store, bad)).toEqual({ ok: false, code: "preflight_evidence_unavailable", counts: null });
    expect([...HOLD_PREFLIGHT_CODES]).toEqual(["preflight_erase_refusal", "preflight_erase_history_uncovered", "preflight_evidence_unavailable"]);
  });
});

// ---- the binding verifier (final-catchup-receipt.md sections 2.1 and 2.2, M3; lander e69236c58794) ----
describe("verifyAcceptedStages: the lease-bound read-only verifier", () => {
  const one = (session: string, accepted = true) => [{ source: "claude", session, records: [{ id: `r-${session}`, rev: 1, accepted }] }];
  const TOKEN = 7;
  /**
   * Stand-ins on this schema (it ends at 047020) for the objects the verifier reads from later slots: 062320's hold row,
   * 062340's coverage function and history, and 062560's registered drain-lease token. Their real SQL texts are pinned
   * against the real schema in hold-preflight-coverage.pglite.test.ts.
   */
  async function standIns(o: { state?: string; sealed?: boolean; token?: number | null; coverage?: "before" | "after" | "null" } = {}) {
    await db.exec(`DROP TABLE IF EXISTS sessions.ingest_org_admission_holds; DROP TABLE IF EXISTS sessions.cutover_drain_leases;
      DROP TABLE IF EXISTS sessions.ingest_org_erasure_history; DROP FUNCTION IF EXISTS sessions.ingest_org_erasure_history_coverage_start();
      CREATE TABLE sessions.ingest_org_admission_holds (held_org text, state text, sealed_at timestamptz);
      CREATE TABLE sessions.cutover_drain_leases (effect_org text PRIMARY KEY, token bigint);
      CREATE TABLE sessions.ingest_org_erasure_history (erased_org text, at timestamptz);`);
    await db.query("INSERT INTO sessions.ingest_org_admission_holds VALUES ($1, $2, CASE WHEN $3 THEN now() - interval '1 hour' ELSE NULL END)", [A.orgId, o.state ?? "marker_attempted", o.sealed !== false]);
    if (o.token !== null) await db.query("INSERT INTO sessions.cutover_drain_leases VALUES ($1, $2)", [A.orgId, o.token ?? TOKEN]);
    const start = o.coverage === "null" ? "NULL::timestamptz" : o.coverage === "after" ? "now() + interval '1 day'" : "'2000-01-01T00:00:00Z'::timestamptz";
    await db.exec(`CREATE FUNCTION sessions.ingest_org_erasure_history_coverage_start() RETURNS timestamptz LANGUAGE sql STABLE AS $$ SELECT ${start} $$`);
  }
  afterEach(async () => {
    await db.exec(`DROP TABLE IF EXISTS sessions.ingest_org_admission_holds; DROP TABLE IF EXISTS sessions.cutover_drain_leases;
      DROP TABLE IF EXISTS sessions.ingest_org_erasure_history; DROP FUNCTION IF EXISTS sessions.ingest_org_erasure_history_coverage_start();`);
  });
  const lease = (alive: () => boolean = () => true, token = TOKEN) => ({ token, alive, renew: async () => {}, release: async () => {} }) as unknown as VerifyInput["lease"];
  const session = (log: string[] = []): VerifyInput["sql"] => async (text, params) => {
    log.push(text.trim().split(/\s+/).join(" "));
    return (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
  };
  const verify = (store: ObjectStore, over: Partial<VerifyInput> = {}) =>
    verifyAcceptedStages({ org: A.orgId, sql: session(), store, keyRoot: ROOT, lease: lease(), leaseToken: TOKEN, ...over });
  const readOnly = (store: ObjectStore): ObjectStore => new Proxy(store, {
    get(t, prop) {
      if (prop === "put" || prop === "delete" || prop === "deleteVersion") return async () => { throw new Error("verifier_wrote"); };
      const v = Reflect.get(t, prop); return typeof v === "function" ? v.bind(t) : v;
    },
  });
  const sha256Of = async (store: ObjectStore, key: string) => sha(await readAll(await store.get(objectKey(key))));
  /** Clear SQL's stage rows between scenarios of one test (afterEach does it between tests). */
  const resetSql = () => db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.ingest_lazy_ack_decisions;
    DELETE FROM sessions.ingest_lazy_native_slots; DELETE FROM sessions.ingest_receipt_seats; DELETE FROM sessions.ingest_stage_intents;
    DELETE FROM sessions.ingest_claim_attempts; DELETE FROM sessions.ingest_batches; DELETE FROM sessions.ingest_claim_sessions;
    DELETE FROM sessions.owner_buffered_parity; SET session_replication_role = origin;`);
  /** Export then drain: every listed stage exported (sidecar, completion) and the live ones drained (marker). */
  async function prepared(stages: { session: string; accepted?: boolean }[]) {
    const store = scratch();
    await backfillFence(store, A);
    await grantAuthority(store);
    const seeded = [];
    for (const st of stages) seeded.push(await stageInBoth(store, one(st.session, st.accepted !== false)));
    await run(store);
    await drain(store);
    return { store, seeded };
  }

  test("PASS: a drained stage and a not-live (refused) stage; exact receipt digests; one read-only snapshot; nothing written", async () => {
    await standIns();
    const { store, seeded } = await prepared([{ session: "s1" }, { session: "s2", accepted: false }]);
    const log: string[] = [];
    const r = await verifyAcceptedStages({ org: A.orgId, sql: session(log), store: readOnly(store), keyRoot: ROOT, lease: lease(), leaseToken: TOKEN });
    if (r.result !== "pass") throw new Error(`expected pass, got ${r.code}`);
    expect(r.stages).toBe(2);
    const rel = (k: string) => k.slice(`${ROOT}/${A.orgId}/`.length);
    const byKey = [...seeded].sort((x, y) => utf8Compare(rel(x.key), rel(y.key)));
    const want = await Promise.all(byKey.map(async (s, i) => {
      const live = s === seeded[0];
      return { stageKey: rel(s.key), sidecarSha256: await sha256Of(store, s.key + ACCEPTED_SUFFIX), objectSha256: s.sha256,
        disposition: live ? "drained" : "refused", markerSha256: live ? await sha256Of(store, s.key + ".drained.json") : "",
        evidenceSha256: live ? "" : await sha256Of(store, s.key + ACCEPTED_SUFFIX), _i: i };
    }));
    expect(r.entries).toEqual(want.map(({ _i, ...e }) => e));
    expect(r.stagesSha256).toBe(sha(jcs(r.entries)));
    expect(r.derivedSha256).toBe(sha(jcs(r.entries.map((e) => ({ stageKey: e.stageKey, sidecarSha256: e.sidecarSha256 })))));
    expect(r.completionSha256).toBe(await sha256Of(store, acceptedCompleteKey(ROOT, A.orgId)));
    expect([r.superseded, r.unacknowledged, r.supersededSha256, r.unacknowledgedSha256]).toEqual([0, 0, sha("[]"), sha("[]")]);
    expect(r.verifySnapshot).toMatch(/^\d+:\d+:/);
    expect(log[0]).toBe("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    expect(log.filter((l) => l.startsWith("BEGIN"))).toHaveLength(1);
    // The snapshot ends with ROLLBACK; then ONE fresh statement re-reads the registered token (lander ca5d14ba0fd0).
    expect(log.at(-2)).toBe("ROLLBACK");
    expect(log.at(-1)).toBe("SELECT l.token::text AS token FROM sessions.cutover_drain_leases AS l WHERE l.effect_org = $1");
  });

  test("DIGEST CONTROLS: a nonempty matching set passes; a COUNT-PRESERVING SWAP of two sidecars refuses; a single-byte change refuses", async () => {
    await standIns();
    const { store, seeded } = await prepared([{ session: "s1" }, { session: "s2" }]);
    expect((await verify(store)).result).toBe("pass"); // the nonempty matching control
    const [a, b] = seeded.map((s) => s.key + ACCEPTED_SUFFIX);
    const ab = await readAll(await store.get(objectKey(a!))), bb = await readAll(await store.get(objectKey(b!)));
    await store.put(objectKey(a!), bb, {});
    await store.put(objectKey(b!), ab, {});
    expect(await verify(store)).toMatchObject({ result: "refused", code: "verify_sidecar_mismatch" }); // same counts, swapped
    await store.put(objectKey(a!), ab, {});
    await store.put(objectKey(b!), bb, {});
    expect((await verify(store)).result).toBe("pass");
    const changed = new TextEncoder().encode(dec.decode(ab).replace('"v":2', '"v": 2'));
    await store.put(objectKey(a!), changed, {});
    expect(await verify(store)).toMatchObject({ result: "refused", code: "verify_sidecar_mismatch" });
    expect(jcs([])).toBe("[]"); // the empty set hashes the two bytes []
  });

  test("an undrained live stage (no marker) is verify_stage_nonterminal; a sidecar removed or an orphan live sidecar is verify_coverage_incomplete", async () => {
    await standIns();
    const { store, seeded } = await prepared([{ session: "s1" }]);
    await store.delete(objectKey(seeded[0]!.key + ".drained.json"));
    expect(await verify(store)).toMatchObject({ result: "refused", code: "verify_stage_nonterminal" });
    await resetSql();
    const p2 = await prepared([{ session: "s2" }]);
    await p2.store.delete(objectKey(p2.seeded[0]!.key + ACCEPTED_SUFFIX));
    expect(await verify(p2.store)).toMatchObject({ result: "refused", code: "verify_coverage_incomplete" });
    await resetSql();
    const p3 = await prepared([{ session: "s3" }]);
    expect((await verify(p3.store)).result).toBe("pass"); // the control
    await p3.store.put(objectKey(`${ROOT}/${A.orgId}/buffered-batches/v1/orphan${ACCEPTED_SUFFIX}`), enc.encode("{}"), {});
    expect(await verify(p3.store)).toMatchObject({ result: "refused", code: "verify_coverage_incomplete" });
  });

  test("ERASE CODES by history position: object gone with coverage after the stage (gap), no later history (unexplained), later history (unattributable); a foreign marker too", async () => {
    for (const [coverage, history, code] of [["after", false, "erase_history_gap"], ["null", false, "erase_history_gap"], ["before", false, "erase_unexplained"], ["before", true, "erase_scope_unattributable"]] as const) {
      await standIns({ coverage });
      const { store, seeded } = await prepared([{ session: "s1" }]);
      await store.delete(objectKey(seeded[0]!.key));
      if (history) await db.query("INSERT INTO sessions.ingest_org_erasure_history VALUES ($1, now())", [A.orgId]);
      expect([coverage, history, await verify(store)]).toEqual([coverage, history, { v: 1, kind: "accepted-stage-verification", result: "refused", code }]);
      await db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.ingest_lazy_ack_decisions;
        DELETE FROM sessions.ingest_lazy_native_slots; DELETE FROM sessions.ingest_receipt_seats; DELETE FROM sessions.ingest_stage_intents;
        DELETE FROM sessions.ingest_claim_attempts; DELETE FROM sessions.ingest_batches; DELETE FROM sessions.ingest_claim_sessions;
        DELETE FROM sessions.owner_buffered_parity; SET session_replication_role = origin;`);
    }
    await standIns();
    const { store, seeded } = await prepared([{ session: "s9" }]);
    await store.put(objectKey(seeded[0]!.key + ".drained.json"), enc.encode(JSON.stringify({ v: 1, kind: "buffered-erased", outcome: "drained", staged_sha256: seeded[0]!.sha256 })), {});
    expect(await verify(store)).toMatchObject({ result: "refused", code: "erase_unexplained" });
  });

  test("LEASE and SEAL: not alive, another token, a registered token that differs, alive at the start but lost by the end, or a hold not sealed refuse", async () => {
    await standIns();
    const { store } = await prepared([{ session: "s1" }]);
    expect(await verify(store, { lease: lease(() => false) })).toMatchObject({ code: "verify_lease_not_current" });
    expect(await verify(store, { lease: lease(() => true, TOKEN + 1) })).toMatchObject({ code: "verify_lease_not_current" });
    await db.query("UPDATE sessions.cutover_drain_leases SET token = $1", [TOKEN + 1]);
    expect(await verify(store)).toMatchObject({ code: "verify_lease_not_current" });
    await db.query("UPDATE sessions.cutover_drain_leases SET token = $1", [TOKEN]);
    let calls = 0;
    expect(await verify(store, { lease: lease(() => ++calls < 2) })).toMatchObject({ code: "verify_lease_not_current" }); // lost by the end
    await db.query("UPDATE sessions.ingest_org_admission_holds SET state = 'held', sealed_at = NULL");
    expect(await verify(store)).toMatchObject({ code: "verify_snapshot_not_post_seal" });
    await db.exec("DROP TABLE sessions.cutover_drain_leases");
    await db.query("UPDATE sessions.ingest_org_admission_holds SET state = 'sealed', sealed_at = now() - interval '1 hour'");
    expect(await verify(store)).toMatchObject({ code: "verify_evidence_unavailable" }); // 062560 absent: fail closed
  });

  test("REGRESSION (lander ca5d14ba0fd0): only the SQL registration advances during the IO, the handle stays alive and unchanged: refused", async () => {
    await standIns();
    const { store } = await prepared([{ session: "s1" }]);
    expect((await verify(store)).result).toBe("pass"); // the control
    // A higher token committed while the snapshot was open (here: right after the verifier's ROLLBACK, before its
    // final checks). The fixed snapshot never sees it; the fresh statement must.
    const advancing: VerifyInput["sql"] = async (text, params) => {
      const rows = (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
      if (text.trim() === "ROLLBACK") await db.query("UPDATE sessions.cutover_drain_leases SET token = token + 1 WHERE effect_org = $1", [A.orgId]);
      return rows;
    };
    let aliveCalls = 0;
    const steady = lease(() => { aliveCalls++; return true; }); // alive and unchanged throughout
    expect(await verify(store, { sql: advancing, lease: steady })).toMatchObject({ result: "refused", code: "verify_lease_not_current" });
    expect(aliveCalls).toBeGreaterThanOrEqual(2);
    // A fresh-statement failure after a clean rollback is unavailable, never a pass.
    await db.query("UPDATE sessions.cutover_drain_leases SET token = $1", [TOKEN]);
    let rolled = false;
    const failsAfter: VerifyInput["sql"] = async (text, params) => {
      if (rolled) throw new Error("connection lost");
      const rows = (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
      if (text.trim() === "ROLLBACK") rolled = true;
      return rows;
    };
    expect(await verify(store, { sql: failsAfter })).toMatchObject({ result: "refused", code: "verify_evidence_unavailable" });
  });

  test("PATH B is ineligible (lander ca5d14ba0fd0): a stage with a no_head_parity proof record refuses verify_path_b_ineligible", async () => {
    await standIns();
    const { store, seeded } = await prepared([{ session: "s1" }]);
    expect((await verify(store)).result).toBe("pass"); // the control
    await store.put(objectKey(acceptedProofKey(ROOT, A.orgId, seeded[0]!.key)),
      enc.encode(JSON.stringify({ v: 1, kind: "buffered-accepted-proof", proof: "no_head_parity", stage_sha256: seeded[0]!.sha256, max_age_seconds: 3600 })), {});
    expect(await verify(store)).toMatchObject({ result: "refused", code: "verify_path_b_ineligible" });
  });

  test("COMPLETION: revoked or absent is invalid; replaced during the run is changed; a ROLLBACK failure is unavailable", async () => {
    await standIns();
    const { store } = await prepared([{ session: "s1" }]);
    const ck = objectKey(acceptedCompleteKey(ROOT, A.orgId));
    const original = await readAll(await store.get(ck));
    await store.put(ck, enc.encode(JSON.stringify({ v: 1, kind: "buffered-accepted-revoked", revokedAtMs: 1 })), {});
    expect(await verify(store)).toMatchObject({ code: "verify_completion_invalid" });
    await store.put(ck, original, {});
    let reads = 0;
    const swapping = new Proxy(store, { get(t, prop) {
      if (prop === "getObject") return async (k: unknown, ...rest: unknown[]) => {
        if (String(k) === String(ck) && ++reads === 2) {
          const doc = JSON.parse(dec.decode(original)); doc.completedAtMs += 1;
          await store.put(ck, enc.encode(JSON.stringify(doc)), {});
        }
        return (t.getObject as (...a: unknown[]) => unknown).apply(t, [k, ...rest]);
      };
      const v = Reflect.get(t, prop); return typeof v === "function" ? v.bind(t) : v;
    } }) as ObjectStore;
    expect(await verify(swapping)).toMatchObject({ code: "verify_completion_changed" });
    await store.put(ck, original, {});
    const noRollback: VerifyInput["sql"] = async (text, params) => {
      if (text.trim() === "ROLLBACK") { await db.query("ROLLBACK"); throw new Error("reset"); }
      return (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
    };
    expect(await verify(store, { sql: noRollback })).toMatchObject({ code: "verify_evidence_unavailable" });
    expect((await verify(store)).result).toBe("pass"); // the control
    for (const bad of [{ org: "" }, { leaseToken: 0 }, { pageSize: 0 }, { keyRoot: "BAD" }]) expect(await verify(store, bad)).toMatchObject({ code: "verify_evidence_unavailable" });
  });
});
