import { afterAll, afterEach, beforeAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { zstdDecompressSync } from "node:zlib";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { ObjectStoreError, objectKey, readAll, type ObjectStore } from "../../shared/vendor.ts";
import { CANDIDATE_KEYS, EXPORT_IO_CONCURRENCY_REFUSED, EXPORT_PHASES, NO_HEAD_PARITY_MAX_AGE_SECONDS, SLOT_KEYS_PAGE, VERDICT_PAGE, VERDICT_PAGE_SLOT_SET, acceptedProofKey, exportAcceptedStages, failureCode, exportLockKey, scopedExportSql, type ExportOptions, type ExportSql } from "../accepted-stage-export.ts";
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

  test("the claim-sessions side row must be this claim's, for this org, workspace and user: another's or none is not live", async () => {
    const store = scratch();
    await backfillFence(store, A);
    const s = await seed(A, [{ source: "claude", session: "sess-1", records: [{ id: "a", rev: 1 }] }]);
    await run(store);
    expect((await verdict(store, s.key))!.live).toBe(true);
    // Each identity column alone: the row is still found by its primary key, and refused on the identity.
    for (const [column, own] of [["org_id", A.orgId], ["workspace_id", A.workspaceId], ["user_id", A.userId]] as const) {
      await db.exec(`SET session_replication_role = replica; UPDATE sessions.ingest_claim_sessions SET ${column} = 'other'; SET session_replication_role = origin`);
      await run(store);
      expect((await verdict(store, s.key))!.live).toBe(false);
      await db.exec("SET session_replication_role = replica");
      await db.query(`UPDATE sessions.ingest_claim_sessions SET ${column} = $1`, [own]);
      await db.exec("SET session_replication_role = origin");
      await run(store);
      expect((await verdict(store, s.key))!.live).toBe(true);
    }
    await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_claim_sessions; SET session_replication_role = origin");
    await run(store);
    expect((await verdict(store, s.key))!.live).toBe(false);
  });

  test("the verdict's plan probes claim_sessions once per record, by its primary key (not three times, not by the session index)", async () => {
    // Many claims of ONE session: the session index returns them all, the primary key exactly one.
    const seeded: Seeded[] = [];
    for (let i = 0; i < 8; i++) seeded.push(await seed(A, [{ source: "claude", session: "sess-1", records: [{ id: `r${i}`, rev: 1 }] }]));
    await db.exec("ANALYZE sessions.ingest_claim_sessions");
    await db.exec("BEGIN; SET LOCAL enable_seqscan = off");
    let plan: string;
    try {
      plan = (await db.query<{ "QUERY PLAN": string }>(`EXPLAIN ${scopedExportSql(VERDICT_PAGE, true)}`, [[A.orgId], seeded.map((x) => x.key), null, null]))
        .rows.map((r) => r["QUERY PLAN"]).join("\n");
    } finally {
      await db.exec("ROLLBACK");
    }
    // `judged` is computed once: inlined into `kept`, its subplans appear once per use of `live` (three).
    expect(plan.match(/ on ingest_claim_sessions cs/gu)?.length).toBe(1);
    expect(plan).toContain("ingest_claim_sessions_pkey");
    expect(plan).not.toContain("ingest_claim_sessions_session_idx");
    expect(plan.match(/ on ingest_lazy_native_slots ns/gu)?.length).toBe(1);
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
      requestTimeoutMs: 30_000, progressEvery: 10, prefetch: true, noHeadParityOrgs: [], noHeadParityMaxAgeSeconds: null, slotRead: "probe" });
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
    // Full jitter under the first ceiling (250 ms).
    expect(pauses.every((ms) => Number.isInteger(ms) && ms >= 0 && ms <= 250)).toBe(true);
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

describe("export throughput: concurrent stale pass, bounded reads, progress, one page ahead", () => {
  const one = [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }];
  const QUIET: Partial<ExportOptions> = { progress: () => {}, phaseLine: () => {} };
  const pause = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
  const passThrough = (target: ObjectStore, prop: PropertyKey) => {
    const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
    return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
  };
  /** `inner` with the GETs of keys `match` selects delayed, counted, and their peak in flight recorded. */
  function gauge(inner: ObjectStore, match: (key: string) => boolean, delayMs = 10) {
    const g = { calls: 0, inFlight: 0, max: 0 };
    const store = new Proxy(inner, {
      get(target, prop) {
        if (prop !== "getObject") return passThrough(target, prop);
        return async (key: unknown, ...rest: unknown[]) => {
          if (!match(String(key))) return (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
          g.calls++;
          g.max = Math.max(g.max, ++g.inFlight);
          try {
            await pause(delayMs);
            return await (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
          } finally { g.inFlight--; }
        };
      },
    });
    return { store, g };
  }
  /** `inner` whose getObject of keys `match` selects is replaced by `fail(call number)` (undefined: the real read). */
  function faulty(inner: ObjectStore, match: (key: string) => boolean, fail: (n: number) => Promise<unknown> | undefined) {
    const g = { calls: 0 };
    const store = new Proxy(inner, {
      get(target, prop) {
        if (prop !== "getObject") return passThrough(target, prop);
        return async (key: unknown, ...rest: unknown[]) => {
          if (match(String(key))) {
            const injected = fail(++g.calls);
            if (injected) return injected;
          }
          return (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
        };
      },
    });
    return { store, g };
  }
  const fakeMeta = (key: unknown) => ({ key, size: 1, lastModified: new Date(0), version: { eTag: "x" }, metadata: {} });
  type Gauge = { active: number; max: number };
  const gaugeOf = (): Gauge => ({ active: 0, max: 0 });
  /** Runs `onAbort` once `signal` aborts (as fetch does); with no signal, fails at once (it could never end). */
  const untilAborted = (g: Gauge, signal: AbortSignal | undefined, onAbort: (reason: unknown) => void) => {
    g.max = Math.max(g.max, ++g.active);
    const done = (reason: unknown) => { g.active--; onAbort(reason); };
    if (!signal) done(new Error("no_signal"));
    else if (signal.aborted) done(signal.reason);
    else signal.addEventListener("abort", () => done(signal.reason), { once: true });
  };
  /** A request held until its signal aborts (headers never arrive), counted while active. */
  const heldRequest = (g: Gauge, signal: AbortSignal | undefined) => new Promise<never>((_, reject) => untilAborted(g, signal, reject));
  /** A response whose body is held until the signal aborts, then errors (as a fetch body does). */
  const heldBody = (g: Gauge, k: unknown, signal: AbortSignal | undefined) =>
    Promise.resolve({ meta: fakeMeta(k), body: new ReadableStream<Uint8Array>({ start(c) { untilAborted(g, signal, (reason) => c.error(reason)); } }) });
  const signalOf = (rest: unknown[], at: number) => (rest[at] as { signal?: AbortSignal } | undefined)?.signal;
  const resetBody = () => new ReadableStream<Uint8Array>({ start(c) { c.error(Object.assign(new Error("socket reset"), { code: "ECONNRESET" })); } });
  const dropOutbox = async (keys: string[]) => {
    await db.exec("SET session_replication_role = replica");
    await db.query("DELETE FROM sessions.ingest_buffer_outbox WHERE active_stage_token IN (SELECT stage_token FROM sessions.ingest_stage_intents WHERE stage_key = ANY($1::text[]))", [keys]);
    await db.exec("SET session_replication_role = origin");
  };
  /** Six live sidecars on each store, then four of the stages leave the candidate set (the stale pass's work). */
  async function stalePass(stores: ObjectStore[]) {
    const stages: Seeded[] = [];
    for (let i = 0; i < 6; i++) stages.push(await seed(A, [{ source: "claude", session: `t${i}`, records: [{ id: `t${i}`, rev: 1 }] }]));
    for (const store of stores) {
      await backfillFence(store, A);
      expect(await run(store, QUIET)).toMatchObject({ live: 6, written: 6, failed: 0 });
    }
    const gone = stages.slice(0, 4).map((s) => s.key).sort();
    await dropOutbox(gone);
    return { gone, kept: stages.slice(4).map((s) => s.key) };
  }

  test("the stale pass reads sidecars concurrently (at most --concurrency) with results identical to the serial pass", async () => {
    const [s1, s2] = [scratch(), scratch()];
    const { gone, kept } = await stalePass([s1, s2]);
    const isGone = (k: string) => gone.some((g) => k === objectKey(g + ACCEPTED_SUFFIX));
    const serial = gauge(s1, isGone), wide = gauge(s2, isGone);
    const a = await run(serial.store, { ...QUIET, concurrency: 1 });
    const b = await run(wide.store, { ...QUIET, concurrency: 3 });
    // Only the stale pass reads a non-candidate's sidecar: one read each, in both modes.
    expect(serial.g).toMatchObject({ calls: 4, max: 1 });
    expect(wide.g.calls).toBe(4);
    expect(wide.g.max).toBeGreaterThan(1);
    expect(wide.g.max).toBeLessThanOrEqual(3);
    expect(b).toEqual(a);
    expect(a).toMatchObject({ rows: 2, superseded: 4, failed: 0, orgs: { already_complete: 1, incomplete: 0 } });
    for (const store of [s1, s2]) {
      for (const k of gone) expect(JSON.parse(await readText(store, k + SUPERSEDED_SUFFIX))).toMatchObject({ v: 1, kind: "buffered-superseded" });
      for (const k of kept) expect(await exists(store, k + SUPERSEDED_SUFFIX)).toBe(false);
    }
    const names = async (store: ObjectStore) => (await allKeys(store)).map((k) => k.slice(0, k.lastIndexOf("@")));
    expect(await names(s2)).toEqual(await names(s1));
  });

  test("the concurrent stale pass fails exactly as the serial one: the first key in order decides, nothing superseded", async () => {
    const stores = [scratch(), scratch(), scratch()];
    const { gone } = await stalePass(stores);
    for (const [i, concurrency] of [1, 3, 16].entries()) {
      const inner = stores[i]!;
      // The first stale key (in listing order) fails slowly and transiently; the last one is invalid at once.
      await inner.put(objectKey(gone[3]! + ACCEPTED_SUFFIX), enc.encode("{not json"), { contentType: "application/json" });
      const { store } = faulty(inner, (k) => k === objectKey(gone[0]! + ACCEPTED_SUFFIX),
        () => pause(40).then(() => { throw new ObjectStoreError("transient", "fs", "injected 503", { status: 503 }); }));
      const summary = await run(store, { ...QUIET, concurrency, transientAttempts: 1 });
      expect(summary).toMatchObject({ superseded: 0, failed: 1, failed_codes: { supersede_store_transient: 1 }, orgs: { incomplete: 1 } });
      for (const k of gone) expect(await exists(inner, k + SUPERSEDED_SUFFIX)).toBe(false);
    }
  });

  test("a stalled read is aborted at its timeout, retried as transient only after it ended, then fails with its usual code (never absent)", async () => {
    const sidecarOf = (s: Seeded) => (k: string) => k === objectKey(s.key + ACCEPTED_SUFFIX);
    const cases: [string, (s: Seeded) => (k: string) => boolean, (g: Gauge, k: unknown, signal: AbortSignal | undefined) => Promise<unknown>, string][] = [
      ["sidecar request", sidecarOf, (g, _k, signal) => heldRequest(g, signal), "store_transient"],
      ["sidecar body", sidecarOf, heldBody, "store_transient"],
      ["fence request", () => (k) => k.endsWith("upload-fences.json"), (g, _k, signal) => heldRequest(g, signal), "fence_ledger_store_transient"],
    ];
    for (const [name, match, stall, code] of cases) {
      const inner = scratch();
      await backfillFence(inner, A);
      const s = await seed(A, one);
      let calls = 0;
      const g = gaugeOf();
      const m = match(s);
      const store = new Proxy(inner, {
        get(target, prop) {
          if (prop !== "getObject") return passThrough(target, prop);
          return async (key: unknown, ...rest: unknown[]) => {
            if (m(String(key))) { calls++; return stall(g, key, signalOf(rest, 1)); }
            return (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
          };
        },
      });
      const summary = await run(store, { ...QUIET, requestTimeoutMs: 25, sleep: async () => {} });
      // Five attempts, one at a time, every one ended before the next (and before the export returned).
      expect([name, calls, g.max, g.active]).toEqual([name, 5, 1, 0]);
      expect(summary).toMatchObject({ written: 0, failed: 1, failed_codes: { [code]: 1 }, orgs: { incomplete: 1 } });
      expect(await exists(inner, s.key + ACCEPTED_SUFFIX)).toBe(false);
      await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;");
    }
  });

  test("lander control: a held stale-pass LIST at concurrency 1 never has more than one request in flight, and none at return", async () => {
    for (const prefetch of [false, true]) {
      const inner = scratch();
      await backfillFence(inner, A);
      await seed(A, one);
      let lists = 0;
      const g = gaugeOf();
      const store = new Proxy(inner, {
        get(target, prop) {
          if (prop !== "list") return passThrough(target, prop);
          return async (prefix: unknown, cursor?: string, ...rest: unknown[]) => {
            if (String(prefix).includes("/buffered-batches/")) { lists++; return heldRequest(g, signalOf(rest, 0)); }
            return target.list(prefix as never, cursor);
          };
        },
      });
      const summary = await run(store, { ...QUIET, concurrency: 1, prefetch, requestTimeoutMs: 25, sleep: async () => {} });
      expect([lists, g.max, g.active]).toEqual([5, 1, 0]);
      expect(summary).toMatchObject({ written: 1, failed: 1, failed_codes: { supersede_store_transient: 1 }, orgs: { incomplete: 1 } });
      await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;");
    }
  });

  test("sidecar GETs: a transient once (a 503, a stall, a reset mid-body) is retried and counted normally; always transient fails; 403 is never retried", async () => {
    const g = gaugeOf();
    const cases: [string, (n: number, k: unknown, signal: AbortSignal | undefined) => Promise<unknown> | undefined, number, Record<string, unknown>][] = [
      ["503 once", (n) => (n === 1 ? Promise.reject(new ObjectStoreError("transient", "fs", "injected", { status: 503 })) : undefined), 2, { written: 1, failed: 0, failed_codes: {} }],
      ["stall once", (n, _k, signal) => (n === 1 ? heldRequest(g, signal) : undefined), 2, { written: 1, failed: 0, failed_codes: {} }],
      ["reset mid-body once", (n, k) => (n === 1 ? Promise.resolve({ meta: fakeMeta(k), body: resetBody() }) : undefined), 2, { written: 1, failed: 0, failed_codes: {} }],
      ["reset mid-body always", (_n, k) => Promise.resolve({ meta: fakeMeta(k), body: resetBody() }), 5, { written: 0, failed: 1, failed_codes: { store_transient: 1 } }],
      ["503 always", () => Promise.reject(new ObjectStoreError("transient", "fs", "injected", { status: 503 })), 5, { written: 0, failed: 1, failed_codes: { store_transient: 1 } }],
      ["403", () => Promise.reject(new ObjectStoreError("unauthorized", "fs", "injected", { status: 403 })), 1, { written: 0, failed: 1, failed_codes: { store_unauthorized: 1 } }],
    ];
    for (const [name, fail, calls, expected] of cases) {
      const inner = scratch();
      await backfillFence(inner, A);
      const s = await seed(A, one);
      let n = 0;
      const sidecar = objectKey(s.key + ACCEPTED_SUFFIX);
      const store = new Proxy(inner, {
        get(target, prop) {
          if (prop !== "getObject") return passThrough(target, prop);
          return async (key: unknown, ...rest: unknown[]) => {
            if (String(key) === sidecar) {
              const injected = fail(++n, key, signalOf(rest, 1));
              if (injected) return injected;
            }
            return (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
          };
        },
      });
      const pauses: number[] = [];
      const summary = await run(store, { ...QUIET, requestTimeoutMs: 25, sleep: async (ms) => { pauses.push(ms); }, random: () => 0.5 });
      // Once written, the stale pass reads the sidecar once more (the real read then).
      expect([name, n]).toEqual([name, calls + summary.written]);
      expect(summary).toMatchObject(expected);
      expect(await exists(inner, s.key + ACCEPTED_SUFFIX)).toBe(summary.written === 1);
      // Full jitter: half of each ceiling (250 ms doubling) with random() = 0.5.
      expect(pauses).toEqual([125, 250, 500, 1000].slice(0, calls - 1));
      await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;");
    }
  });

  test("phase timing: fixed-format lines after each progress line and at the end, numbers and fixed labels only, counts match the run", async () => {
    const keys: string[] = [];
    for (let i = 0; i < 5; i++) keys.push((await seed(A, [{ source: "claude", session: `t${i}`, records: [{ id: `t${i}`, rev: 1 }] }])).key);
    const B = { ...A, userId: "user-2" };
    keys.push((await seed(B, [{ source: "claude", session: "u2", records: [{ id: "u2", rev: 1 }] }])).key);
    const store = scratch();
    await backfillFence(store, A);
    await backfillFence(store, B);
    const progressLines: string[] = [], allLines: string[] = [];
    const summary = await run(store, { pageSize: 1, progressEvery: 2, progress: (l) => progressLines.push(l), phaseLine: (l) => allLines.push(l) });
    expect(summary).toMatchObject({ rows: 6, written: 6, failed: 0, orgs: { complete: 1 } });
    expect(progressLines).toHaveLength(3);
    // After each progress line (pages 2, 4, 6): the verdict-pages line, then the phase line; one more phase line at the end.
    expect(allLines.map((l) => l.split(" ")[1])).toEqual(["verdict_pages", "phases", "verdict_pages", "phases", "verdict_pages", "phases", "phases"]);
    const field = String.raw`=(\d+)ms/(\d+)c/(\d+\.\d)%`;
    const shape = new RegExp(`^accepted-stage-export phases at=(page|end) elapsed_ms=(\\d+) ${EXPORT_PHASES.map((l) => `${l}${field}`).join(" ")}$`);
    const parsed = allLines.filter((l) => l.split(" ")[1] === "phases").map((l) => {
      const m = shape.exec(l);
      expect(m).not.toBeNull();
      const values = m!.slice(3).map(Number);
      return { at: m![1], elapsed: Number(m![2]), phase: Object.fromEntries(EXPORT_PHASES.map((label, i) => [label, { ms: values[3 * i]!, calls: values[3 * i + 1]!, pct: values[3 * i + 2]! }])) };
    });
    expect(parsed.map((p) => p.at)).toEqual(["page", "page", "page", "end"]);
    for (const p of parsed) for (const v of Object.values(p.phase)) expect(v.ms >= 0 && v.calls >= 0 && v.pct >= 0).toBe(true);
    const end = parsed.at(-1)!;
    const calls = (l: (typeof EXPORT_PHASES)[number]) => end.phase[l]!.calls;
    // The run's own counts: 6 pages of one row; every row written; then the stale pass and the completion.
    expect([calls("sql_gate"), calls("sql_orgs"), calls("sql_candidates"), calls("sql_verdict"), calls("sql_candidates_in")]).toEqual([1, 1, 1, 6, 1]);
    const tx = 1 + 1 + 6 + 1; // orgs, candidates, six verdict pages, the stale pass's CANDIDATES_IN
    expect([calls("sql_begin"), calls("sql_show"), calls("sql_set"), calls("sql_rollback")]).toEqual([tx, tx, tx, tx]);
    expect([calls("wall_candidates"), calls("wall_fences"), calls("wall_verdict"), calls("wall_rows"), calls("wall_stale"), calls("wall_complete"), calls("wall_release")]).toEqual([1, 6, 6, 6, 1, 1, 1]);
    expect([calls("fence_get"), calls("sidecar_get"), calls("sidecar_put"), calls("sidecar_readback")]).toEqual([6, summary.rows, summary.written, 0]);
    expect([calls("proof_get"), calls("proof_put")]).toEqual([0, 0]);
    expect([calls("completion_list"), calls("completion_get"), calls("completion_put")]).toEqual([1, 1, 2]); // revoke, then complete
    expect([calls("stale_list"), calls("stale_get"), calls("stale_put")]).toEqual([1, 6, 0]);
    expect([calls("lease"), calls("retry_sleep")]).toEqual([2, 0]); // acquire, release
    // The sequential segments never add up to more than the elapsed time (rounding allowed).
    const wall = EXPORT_PHASES.filter((l) => l.startsWith("wall_")).reduce((sum, l) => sum + end.phase[l]!.ms, 0);
    expect(wall).toBeLessThanOrEqual(end.elapsed + 8);
    expect(parsed[0]!.phase.sql_verdict!.calls).toBe(2);
    expect(parsed[1]!.phase.sql_verdict!.calls).toBe(4);
    // Verdict pages: (keys, users, ms) per page since the previous line, plus the run's sums.
    const vshape = /^accepted-stage-export verdict_pages from=(\d+) keys_sum=(\d+) users_sum=(\d+) ms_sum=(\d+) distinct_users=(\d+) pages=((?:\d+:\d+:\d+)(?:,\d+:\d+:\d+)*)$/;
    const vparsed = allLines.filter((l) => l.split(" ")[1] === "verdict_pages").map((l) => {
      const m = vshape.exec(l);
      expect(m).not.toBeNull();
      return { from: Number(m![1]), keys: Number(m![2]), users: Number(m![3]), ms: Number(m![4]), distinct: Number(m![5]), pages: m![6]!.split(",").map((p) => p.split(":").map(Number)) };
    });
    expect(vparsed.map((v) => [v.from, v.keys, v.users, v.pages.length])).toEqual([[1, 2, 2, 2], [3, 4, 4, 2], [5, 6, 6, 2]]);
    expect(vparsed.at(-1)!.distinct).toBe(2);
    for (const v of vparsed) for (const [k, u, ms] of v.pages) expect([k, u, ms! >= 0]).toEqual([1, 1, true]);
    // One statement sample feeds both: at every emission ms_sum IS sql_verdict's ms, and the pages add up to it.
    for (const [i, v] of vparsed.entries()) expect(v.ms).toBe(parsed[i]!.phase.sql_verdict!.ms);
    expect(vparsed.flatMap((v) => v.pages.map((pg) => pg[2]!)).reduce((a, b) => a + b, 0)).toBe(end.phase.sql_verdict!.ms);
    expect(vparsed.at(-1)!.ms).toBe(end.phase.sql_verdict!.ms);
    const text = allLines.join("\n");
    for (const needle of ["org-a", "ws-a", "user-1", "user-2", ORIGIN, "96bulls", "claude", ...keys]) expect(text).not.toContain(needle);
    // One page of all six keys: 6 keys, 2 users.
    const one: string[] = [];
    await run(scratch(), { dryRun: true, pageSize: 10, progressEvery: 1, progress: () => {}, phaseLine: (l) => one.push(l) });
    expect(one.find((l) => l.includes(" verdict_pages "))).toMatch(/ keys_sum=6 users_sum=2 ms_sum=\d+ distinct_users=2 pages=6:2:\d+$/);
    // None with progress off; the summary is unchanged by the timing (no new field).
    const none: string[] = [];
    await run(scratch(), { pageSize: 1, progressEvery: 0, progress: () => {}, phaseLine: (l) => none.push(l) });
    expect(none).toEqual([]);
    expect(Object.keys(summary).sort()).toEqual(["already", "failed", "failed_codes", "fence_absent", "fence_late", "gated", "invalid", "live", "mode", "not_live", "orgs",
      "rows", "superseded", "updated", "would_supersede", "would_write", "written"]);
  });

  /** The phase lines of `lines` (the terminal ones: at=end). */
  const endLines = (lines: string[]) => lines.filter((l) => l.startsWith("accepted-stage-export phases at=end "));

  test("lander HOLD 1: a live-lease refusal at the start (execute and dry run) ends with exactly one terminal phase line; drain_locked wins", async () => {
    for (const dryRun of [false, true]) {
      const store = scratch();
      await backfillFence(store, A);
      await seed(A, one);
      await acquireDrainLock(store, ROOT, { holder: "another-export", ttlMs: 3_600_000, now: () => 1_893_542_400_000, key: exportLockKey(ROOT) });
      const lines: string[] = [];
      await expect(run(store, { dryRun, progress: () => {}, phaseLine: (l) => lines.push(l) })).rejects.toThrow("drain_locked");
      expect([dryRun, lines.length, endLines(lines).length]).toEqual([dryRun, 1, 1]);
      expect(lines[0]).toMatch(/ lease=\d+ms\/1c\//);
      await db.exec("SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; SET session_replication_role = origin;");
    }
  });

  test("lander HOLD 1/4c: a release that throws still ends with exactly one terminal phase line (its error as before)", async () => {
    const inner = scratch();
    await backfillFence(inner, A);
    await seed(A, one);
    const lockKey = objectKey(exportLockKey(ROOT));
    const store = new Proxy(inner, {
      get(target, prop) {
        if (prop !== "put") return passThrough(target, prop);
        // Not async: a synchronous throw escapes the release's own catch, so the release itself throws.
        return (key: unknown, body: Uint8Array, ...rest: unknown[]) => {
          if (String(key) === lockKey && JSON.parse(dec.decode(body)).expiresAtMs === 0) throw new Error("release_injected");
          return (target.put as (...a: unknown[]) => unknown).call(target, key, body, ...rest);
        };
      },
    });
    const lines: string[] = [];
    await expect(run(store, { progress: () => {}, phaseLine: (l) => lines.push(l) })).rejects.toThrow("release_injected");
    expect(endLines(lines)).toHaveLength(1);
    expect(lines.at(-1)).toBe(endLines(lines)[0]);
  });

  test("lander HOLD 2: with a slow SQL connection the verdict ms of both lines stay exactly equal", async () => {
    for (let i = 0; i < 4; i++) await seed(A, [{ source: "claude", session: `v${i}`, records: [{ id: `v${i}`, rev: 1 }] }]);
    const store = scratch();
    await backfillFence(store, A);
    const lines: string[] = [];
    const slow: ExportSql = {
      async query(text, params) {
        const rows = (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
        if (text.trim().startsWith("WITH pol") || text === "ROLLBACK") await pause(5);
        return { rows };
      },
    };
    await exportAcceptedStages({ sql: slow, store, keyRoot: ROOT, dryRun: false, nowMs: () => 1_893_542_400_000, pageSize: 1, progressEvery: 1, progress: () => {}, phaseLine: (l) => lines.push(l) });
    const sums = lines.filter((l) => l.includes(" verdict_pages ")).map((l) => Number(/ ms_sum=(\d+) /.exec(l)![1]));
    const pages = lines.filter((l) => l.includes(" verdict_pages ")).map((l) => Number(/ pages=\d+:\d+:(\d+)$/.exec(l)![1]));
    const phase = lines.filter((l) => l.includes(" phases at=page ")).map((l) => Number(/ sql_verdict=(\d+)ms\//.exec(l)![1]));
    expect(sums).toHaveLength(4);
    expect(sums).toEqual(phase);
    expect(pages.every((ms) => ms >= 5)).toBe(true);
    expect(pages.map((_, i) => pages.slice(0, i + 1).reduce((a, b) => a + b, 0))).toEqual(sums);
  });

  test("lander HOLD 3: progressEvery 0 keeps no per-page verdict records or user set (and prints nothing)", async () => {
    for (let i = 0; i < 4; i++) await seed(A, [{ source: "claude", session: `z${i}`, records: [{ id: `z${i}`, rev: 1 }] }]);
    const probes: { pendingPages: number; distinctUsers: number }[] = [];
    const lines: string[] = [];
    for (const progressEvery of [0, 3]) {
      const store = scratch();
      await backfillFence(store, A);
      await run(store, { pageSize: 1, progressEvery, progress: () => {}, phaseLine: (l) => lines.push(l), phaseProbe: (p) => probes.push(p) });
      if (progressEvery === 0) expect(lines).toEqual([]);
    }
    // Off: nothing kept. On (every 3 of 4 pages): everything flushed at the last page, one user seen.
    expect(probes).toEqual([{ pendingPages: 0, distinctUsers: 0 }, { pendingPages: 0, distinctUsers: 1 }]);
  });

  test("progress: a counts-only line every N pages and after the last; none with 0", async () => {
    const keys: string[] = [];
    for (let i = 0; i < 5; i++) keys.push((await seed(A, [{ source: "claude", session: `p${i}`, records: [{ id: `p${i}`, rev: 1 }] }])).key);
    const store = scratch();
    await backfillFence(store, A);
    let t = 1_893_542_400_000;
    const lines: string[] = [];
    const summary = await run(store, { pageSize: 1, progressEvery: 2, progress: (l) => lines.push(l), nowMs: () => (t += 1000), dryRun: true });
    expect(summary.rows).toBe(5);
    expect(lines.map((l) => /^accepted-stage-export progress pages=(\d+)\/5 rows=(\d+) elapsed_s=\d+ rows_per_s=\d+\.\d{2}$/.exec(l)?.slice(1))).toEqual([["2", "2"], ["4", "4"], ["5", "5"]]);
    const text = lines.join("\n");
    for (const needle of ["org-a", "ws-a", "user-1", ORIGIN, "96bulls", "claude", "p0", ...keys]) expect(text).not.toContain(needle);
    const none: string[] = [];
    await run(store, { pageSize: 1, progressEvery: 0, progress: (l) => none.push(l), dryRun: true });
    expect(none).toEqual([]);
  });

  test("one page ahead reads only the next page's fences: the same SQL order, verdicts, objects and summary as page after page", async () => {
    for (let i = 0; i < 3; i++) await seed(A, [{ source: "claude", session: `q${i}`, records: [{ id: `q${i}`, rev: 1 }] }]);
    await seed(C, [{ source: "claude", session: "q9", records: [{ id: "q9", rev: 1 }] }]);
    const results: { summary: unknown; sql: string[]; objects: Record<string, unknown>; events: string[] }[] = [];
    for (const prefetch of [false, true]) {
      const inner = scratch();
      await backfillFence(inner, A);
      await backfillFence(inner, C);
      const events: string[] = [];
      const sqlLog: string[] = [];
      const sql: ExportSql = {
        async query(text, params) {
          sqlLog.push(text.trim());
          if (text.trim().startsWith("WITH pol")) events.push("verdict");
          return { rows: (await db.query(text, params as unknown[])).rows as Record<string, unknown>[] };
        },
      };
      const store = new Proxy(inner, {
        get(target, prop) {
          if (prop === "getObject") return async (key: unknown, ...rest: unknown[]) => {
            if (String(key).endsWith("upload-fences.json")) events.push("fence");
            return (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
          };
          if (prop !== "put") return passThrough(target, prop);
          return async (key: unknown, ...rest: unknown[]) => {
            const sidecar = String(key).endsWith(ACCEPTED_SUFFIX);
            if (sidecar) { events.push("put"); await pause(100); }
            try { return await (target.put as (...a: unknown[]) => unknown).call(target, key, ...rest); } finally { if (sidecar) events.push("put_done"); }
          };
        },
      });
      const summary = await exportAcceptedStages({ sql, store, keyRoot: ROOT, dryRun: false, nowMs: () => 1_893_542_400_000, pageSize: 1, prefetch, progress: () => {} });
      // Every object's bytes, the fence instance (random per store) masked.
      const objects: Record<string, unknown> = {};
      for (const k of await allKeys(inner)) {
        const key = k.slice(0, k.lastIndexOf("@"));
        if (key.endsWith(ACCEPTED_SUFFIX)) objects[key] = { ...parseAcceptedMarker(await readText(inner, key)), fence: "masked" };
        else if (!key.endsWith("/.drain/export-lock.json") && !key.endsWith("upload-fences.json")) objects[key] = await readText(inner, key);
      }
      results.push({ summary, sql: sqlLog, objects, events });
    }
    const [serial, ahead] = results;
    expect(ahead!.summary).toEqual(serial!.summary);
    expect(ahead!.sql).toEqual(serial!.sql);
    expect(ahead!.objects).toEqual(serial!.objects);
    expect(serial!.summary).toMatchObject({ rows: 4, live: 4, written: 4, failed: 0, orgs: { complete: 2 } });
    // Each verdict is read after the previous page's writes in both modes (never ahead).
    const noFence = (e: string[]) => e.filter((x) => x !== "fence");
    expect(noFence(serial!.events)).toEqual(["verdict", "put", "put_done", "verdict", "put", "put_done", "verdict", "put", "put_done", "verdict", "put", "put_done"]);
    expect(noFence(ahead!.events)).toEqual(noFence(serial!.events));
    expect(serial!.events.slice(0, 6)).toEqual(["fence", "verdict", "put", "put_done", "fence", "verdict"]);
    // One ahead: the next page's fence is read while this page's sidecar is written, still before its own verdict.
    const nth = (e: string[], x: string, n: number) => e.reduce((at, v, i) => (at.length < n && v === x ? [...at, i] : at), [] as number[])[n - 1]!;
    expect(nth(ahead!.events, "fence", 2)).toBeLessThan(nth(ahead!.events, "put_done", 1));
    for (let n = 1; n <= 4; n++) expect(nth(ahead!.events, "fence", n)).toBeLessThan(nth(ahead!.events, "verdict", n));
  });

  test("lander: the v2 gate closing during page 1's sidecar write stops before page 2, with or without prefetch (as page after page)", async () => {
    const keys = [(await seed(A, one)).key, (await seed(A, [{ source: "claude", session: "s2", records: [{ id: "b", rev: 1 }] }])).key].sort();
    for (const prefetch of [false, true]) {
      await db.exec("UPDATE sessions.ingest_claim_sessions_policy SET read_enabled = true");
      const inner = scratch();
      await backfillFence(inner, A);
      let closed = false;
      const store = new Proxy(inner, {
        get(target, prop) {
          if (prop !== "put") return passThrough(target, prop);
          return async (key: unknown, ...rest: unknown[]) => {
            if (!closed && String(key).endsWith(ACCEPTED_SUFFIX)) {
              closed = true;
              // Late in the write: a verdict read ahead for page 2 would have ended by now (the lander's scenario).
              await pause(250);
              await db.exec("UPDATE sessions.ingest_claim_sessions_policy SET read_enabled = false");
            }
            return (target.put as (...a: unknown[]) => unknown).call(target, key, ...rest);
          };
        },
      });
      await expect(run(store, { ...QUIET, pageSize: 1, prefetch })).rejects.toThrow("export_claim_sessions_gate_off");
      expect(closed).toBe(true);
      expect(await exists(inner, keys[0]! + ACCEPTED_SUFFIX)).toBe(true);
      expect(await exists(inner, keys[1]! + ACCEPTED_SUFFIX)).toBe(false);
      // The org stays revoked: no completion restored.
      const doc = JSON.parse(await readText(inner, acceptedCompleteKey(ROOT, A.orgId)));
      expect(doc).toMatchObject({ v: 1, kind: "buffered-accepted-revoked" });
      expect(parseAcceptedComplete(JSON.stringify(doc))).toBeNull();
    }
  });

  test("lander: an unreadable completion object (body resets, retries spent) fails the org, never reads as absent; a 404 is still none", async () => {
    for (const orgs of [undefined, [A.orgId]]) {
      const inner = scratch();
      await backfillFence(inner, A);
      const s = await seed(A, one);
      expect(await run(inner, QUIET)).toMatchObject({ written: 1, orgs: { complete: 1 } });
      // No stage intent left in SQL: the org joins only through its completion object.
      await db.exec(`SET session_replication_role = replica; DELETE FROM sessions.ingest_buffer_outbox; DELETE FROM sessions.ingest_stage_intents;
        SET session_replication_role = origin;`);
      const completion = objectKey(acceptedCompleteKey(ROOT, A.orgId));
      let resets = 0;
      const store = new Proxy(inner, {
        get(target, prop) {
          if (prop !== "getObject") return passThrough(target, prop);
          return async (key: unknown, ...rest: unknown[]) => {
            if (String(key) === completion) { resets++; return { meta: fakeMeta(key), body: resetBody() }; }
            return (target.getObject as (...a: unknown[]) => unknown).call(target, key, ...rest);
          };
        },
      });
      const summary = await run(store, { ...QUIET, sleep: async () => {}, ...(orgs ? { orgs } : {}) });
      expect(resets).toBeGreaterThanOrEqual(5);
      expect(summary).toMatchObject({ failed: 1, failed_codes: { completion_store_transient: 1 }, orgs: { complete: 0, already_complete: 0, incomplete: 1 } });
      // Revoked (never renewed, never left as the old one-stage completion); its stale live sidecar is superseded.
      expect(JSON.parse(await readText(inner, acceptedCompleteKey(ROOT, A.orgId)))).toMatchObject({ v: 1, kind: "buffered-accepted-revoked" });
      expect(await exists(inner, s.key + SUPERSEDED_SUFFIX)).toBe(true);
      // A healthy rerun completes the org at zero stages.
      expect(await run(inner, { ...QUIET, ...(orgs ? { orgs } : {}) })).toMatchObject({ failed: 0, orgs: { already_complete: 1, incomplete: 0 } });
      expect(parseAcceptedComplete(await readText(inner, acceptedCompleteKey(ROOT, A.orgId)))).toMatchObject({ stages: 0 });
    }
    // A definite 404 (no completion object) is none, as before: a scoped org with nothing in SQL or S3 is not visited.
    const empty = scratch();
    expect(await run(empty, { ...QUIET, orgs: [A.orgId] })).toMatchObject({ failed: 0, failed_codes: {}, orgs: { complete: 0, incomplete: 0 } });
  });

  test("options and CLI: request timeout, progress interval, prefetch", async () => {
    for (const bad of [0, 600_001, 1.5]) await expect(run(scratch(), { requestTimeoutMs: bad })).rejects.toThrow("export_request_timeout_invalid");
    for (const bad of [-1, 1.5, 1_000_001]) await expect(run(scratch(), { progressEvery: bad })).rejects.toThrow("export_progress_every_invalid");
    const base = ["--dry-run", "--bucket", "my-bucket"];
    expect(parseExportArgs([...base, "--request-timeout-ms", "5000", "--progress-every", "0", "--no-prefetch"])).toMatchObject({ requestTimeoutMs: 5000, progressEvery: 0, prefetch: false });
    expect(() => parseExportArgs([...base, "--request-timeout-ms", "999"])).toThrow("--request-timeout-ms");
    expect(() => parseExportArgs([...base, "--progress-every", "x"])).toThrow("--progress-every");
  });
});

describe("set-based slot read (slotRead: \"set\"): the same verdict, the slots in one read", () => {
  /** VERDICT_PAGE's text is pinned: this change adds a second statement and must not alter the default one. */
  test("the default statement is byte-identical to the one before; the set statement differs only in the slot read", () => {
    expect(sha(VERDICT_PAGE)).toBe("3d49f3f9f0a008c06d6ba69fe690459dbc42ba9746c0b2a9aaeff23acc344182");
    // The liveness conjunction after `ad.body_accepted` is the same text in both.
    const predicate = (text: string) => text.slice(text.indexOf("AND ad.source_control_version = st.adm_version"), text.indexOf("AND ns.current_session IS NOT DISTINCT FROM rc.session_id") + "AND ns.current_session IS NOT DISTINCT FROM rc.session_id".length);
    expect(predicate(VERDICT_PAGE_SLOT_SET)).toBe(predicate(VERDICT_PAGE));
    expect(predicate(VERDICT_PAGE).length).toBeGreaterThan(900);
    expect(VERDICT_PAGE_SLOT_SET).not.toContain("EXISTS (\n            SELECT 1 FROM sessions.ingest_lazy_ack_decisions");
    expect(VERDICT_PAGE_SLOT_SET.match(/sessions\.ingest_lazy_native_slots/gu)).toHaveLength(1);
    expect(VERDICT_PAGE_SLOT_SET.match(/sessions\.ingest_lazy_ack_decisions/gu)).toHaveLength(1);
    // Everything else: removing the added CTEs, joins and column gives back the default text around the probe.
    for (const kept of ["WITH pol AS MATERIALIZED", "), gate AS MATERIALIZED (", "), kept AS MATERIALIZED (", "ORDER BY st.stage_key"]) expect(VERDICT_PAGE_SLOT_SET).toContain(kept);
  });

  /** Both statements over the same keys in ONE repeatable-read snapshot, as the export runs the set one. */
  async function both(keys: string[], o: { dropKeys?: number } = {}) {
    await db.exec("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    try {
      const probe = (await db.query<Record<string, unknown>>(VERDICT_PAGE, [null, keys, null, null])).rows;
      const slotKeys = (await db.query<{ keys: string[] }>(SLOT_KEYS_PAGE, [null, keys])).rows[0]!.keys;
      const passed = o.dropKeys ? slotKeys.slice(o.dropKeys) : slotKeys;
      const set = (await db.query<Record<string, unknown>>(VERDICT_PAGE_SLOT_SET, [null, keys, null, null, passed])).rows;
      return { probe, set, slotKeys };
    } finally { await db.exec("ROLLBACK"); }
  }
  const withoutFlag = (rows: Record<string, unknown>[]) => rows.map(({ slot_keys_complete: _c, ...rest }) => rest);
  const sql = async (text: string, params: unknown[] = []) => {
    await db.exec("SET session_replication_role = replica");
    try { await db.query(text, params); } finally { await db.exec("SET session_replication_role = origin"); }
  };

  /**
   * One page holding every way a record's ACK decision and native slot can be right or wrong, one stage each (the
   * stage's first record is the mutated one, its second untouched, so partly-live stages are covered too).
   */
  async function mixedPage() {
    const stage = (session: string, o: Parameters<typeof seed>[2] = {}) =>
      seed(A, [{ source: "claude", session, records: [{ id: `${session}-a`, rev: 1 }, { id: `${session}-b`, rev: 1 }] }, { source: "claude", session: `${session}-2`, records: [{ id: `${session}-c`, rev: 1 }] }], o);
    const slotOf = "(SELECT ad.native_key_sha256 FROM sessions.ingest_lazy_ack_decisions ad JOIN sessions.ingest_stage_intents s ON s.claim_token = ad.claim_token WHERE s.stage_key = $1 AND ad.ord = 0)";
    const ackOf = "claim_token = (SELECT s.claim_token FROM sessions.ingest_stage_intents s WHERE s.stage_key = $1) AND ord = 0";
    const stages: Record<string, Seeded> = {};
    stages.clean = await stage("clean");
    stages.notAccepted = await seed(A, [{ source: "claude", session: "na", records: [{ id: "na-a", rev: 1, accepted: false }, { id: "na-b", rev: 1 }] }]);
    stages.allNotAccepted = await seed(A, [{ source: "claude", session: "ana", records: [{ id: "ana-a", rev: 1, accepted: false }] }]);
    for (const [name, mutation] of Object.entries({
      slotOwner: `UPDATE sessions.ingest_lazy_native_slots SET current_owner = 'someone-else' WHERE key_sha256 = ${slotOf}`,
      slotDigest: `UPDATE sessions.ingest_lazy_native_slots SET current_digest = repeat('f', 64) WHERE key_sha256 = ${slotOf}`,
      slotRevision: `UPDATE sessions.ingest_lazy_native_slots SET current_revision = 9 WHERE key_sha256 = ${slotOf}`,
      slotSession: `UPDATE sessions.ingest_lazy_native_slots SET current_session = 'another-session' WHERE key_sha256 = ${slotOf}`,
      slotSourceNull: `UPDATE sessions.ingest_lazy_native_slots SET current_source = NULL, current_owner = NULL, current_revision = NULL, current_digest = NULL, current_reset_epoch = NULL, current_fence_epoch = NULL WHERE key_sha256 = ${slotOf}`,
      slotSeat: `UPDATE sessions.ingest_lazy_native_slots SET current_seat_key = NULL WHERE key_sha256 = ${slotOf}`,
      slotRecord: `UPDATE sessions.ingest_lazy_native_slots SET record_id = 'another-record' WHERE key_sha256 = ${slotOf}`,
      slotOrigin: `UPDATE sessions.ingest_lazy_native_slots SET origin_id = 'another-origin' WHERE key_sha256 = ${slotOf}`,
      slotOrg: `UPDATE sessions.ingest_lazy_native_slots SET org_id = 'another-org' WHERE key_sha256 = ${slotOf}`,
      ackCandidateKey: `UPDATE sessions.ingest_lazy_ack_decisions SET candidate_key_sha256 = repeat('e', 64) WHERE ${ackOf}`,
      ackDigest: `UPDATE sessions.ingest_lazy_ack_decisions SET candidate_digest = repeat('e', 64) WHERE ${ackOf}`,
      ackVersion: `UPDATE sessions.ingest_lazy_ack_decisions SET source_control_version = 7 WHERE ${ackOf}`,
      ackReset: `UPDATE sessions.ingest_lazy_ack_decisions SET reset_epoch = 3 WHERE ${ackOf}`,
      ackFence: `UPDATE sessions.ingest_lazy_ack_decisions SET fence_epoch = 5 WHERE ${ackOf}`,
      ackMissing: `DELETE FROM sessions.ingest_lazy_ack_decisions WHERE ${ackOf}`,
    })) {
      stages[name] = await stage(name.toLowerCase());
      await sql(mutation, [stages[name]!.key]);
    }
    // A slot row that does not exist at all: the decision points at a key no slot has.
    stages.slotMissing = await stage("slotmissing");
    await sql(`UPDATE sessions.ingest_lazy_ack_decisions SET native_key_sha256 = (SELECT ns.key_sha256 FROM sessions.ingest_lazy_native_slots ns ORDER BY 1 LIMIT 1) WHERE ${ackOf}`, [stages.slotMissing.key]);
    return stages;
  }

  test("equivalence on a mixed page: every stage's row is identical to VERDICT_PAGE's, live and kept lines included", async () => {
    const stages = await mixedPage();
    const keys = Object.values(stages).map((s) => s.key).sort();
    const { probe, set, slotKeys } = await both(keys);
    expect(probe).toHaveLength(keys.length);
    expect(set.every((r) => r.slot_keys_complete === true)).toBe(true);
    expect(withoutFlag(set)).toEqual(probe);
    // The page is a real mix, so the equality above is not vacuous: fully live, partly live and not live stages.
    const keptOf = (key: string) => (probe.find((r) => r.stage_key === key)!.kept as { ords: number[] }[]).flatMap((k) => k.ords).sort();
    expect(keptOf(stages.clean!.key)).toEqual([0, 1, 2]);
    expect(keptOf(stages.notAccepted!.key)).toEqual([1]);
    expect(keptOf(stages.allNotAccepted!.key)).toEqual([]);
    for (const name of ["slotOwner", "slotDigest", "slotRevision", "slotSession", "slotSourceNull", "slotSeat", "slotRecord", "slotOrigin", "slotOrg",
      "ackCandidateKey", "ackDigest", "ackVersion", "ackReset", "ackFence", "ackMissing"])
      expect({ name, kept: keptOf(stages[name]!.key) }).toEqual({ name, kept: [1, 2] });
    // Only accepted decisions' keys are asked for, each once.
    expect(new Set(slotKeys).size).toBe(slotKeys.length);
    expect(slotKeys.length).toBeGreaterThan(40);
  });

  test("equivalence without the lazy policy, with a closed gate, and for two users on one page", async () => {
    const one = await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    const other = await seed(C, [{ source: "claude", session: "s2", records: [{ id: "b", rev: 1 }] }]);
    const gated = await seed({ ...A, userId: "user-gated" }, [{ source: "claude", session: "s3", records: [{ id: "c", rev: 1 }] }], { prove: false });
    const keys = [one.key, other.key, gated.key].sort();
    const lazy = await both(keys);
    expect(withoutFlag(lazy.set)).toEqual(lazy.probe);
    expect(lazy.probe.find((r) => r.stage_key === gated.key)!.gate_reason).not.toBeNull(); // a closed gate, in both
    // No lazy policy: neither statement consults a decision or a slot, and no key is asked for.
    const policy = (await db.query<Record<string, unknown>>("SELECT * FROM sessions.ingest_lazy_policy")).rows[0]!;
    await sql("DELETE FROM sessions.ingest_lazy_policy");
    try {
      const plain = await both(keys);
      expect(plain.slotKeys).toEqual([]);
      expect(withoutFlag(plain.set)).toEqual(plain.probe);
      expect(plain.set.every((r) => r.slot_keys_complete === true)).toBe(true);
    } finally {
      await sql(`INSERT INTO sessions.ingest_lazy_policy SELECT * FROM jsonb_populate_record(NULL::sessions.ingest_lazy_policy, $1::jsonb)`, [JSON.stringify(policy)]);
    }
  });

  test("a slot key that was not passed is reported, never judged as an absent slot in silence", async () => {
    const s = await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }, { id: "b", rev: 1 }] }]);
    const complete = await both([s.key]);
    expect(complete.set.map((r) => r.slot_keys_complete)).toEqual([true]);
    const missing = await both([s.key], { dropKeys: 1 });
    expect(missing.set.map((r) => r.slot_keys_complete)).toEqual([false]);
    // What the guard prevents: with a key missing the row itself would differ from the true verdict.
    expect(withoutFlag(missing.set)).not.toEqual(missing.probe);
  });

  test("the export with slotRead set writes exactly the sidecars and summary of the default read", async () => {
    const stages = await mixedPage();
    const stores = { probe: scratch(), set: scratch() };
    for (const store of Object.values(stores)) await backfillFence(store, A);
    const probeLog: string[] = [], setLog: string[] = [];
    const probe = await run(stores.probe, { pageSize: 7 }, probeLog);
    const set = await run(stores.set, { pageSize: 7, slotRead: "set" }, setLog);
    expect(set).toEqual(probe);
    expect(probe.rows).toBe(Object.keys(stages).length);
    expect(probe.live).toBeGreaterThan(0);
    expect(probe.not_live).toBeGreaterThan(0);
    // (Each scratch store's backfilled fence has its own random instance id; everything else must be equal.)
    const comparable = async (store: ObjectStore, key: string) => {
      const v = (await verdict(store, key))!;
      return { ...v, fence: v.fence ? { ...v.fence, instance: "-" } : v.fence };
    };
    for (const s of Object.values(stages)) expect(await comparable(stores.set, s.key)).toEqual(await comparable(stores.probe, s.key));
    // The default run never issues the new statements; the set run issues one key read and one verdict per page.
    const pages = Math.ceil(Object.keys(stages).length / 7);
    expect(probeLog.filter((t) => t === SLOT_KEYS_PAGE.trim() || t === VERDICT_PAGE_SLOT_SET.trim())).toHaveLength(0);
    expect(probeLog.filter((t) => t === VERDICT_PAGE.trim())).toHaveLength(pages);
    expect(setLog.filter((t) => t === SLOT_KEYS_PAGE.trim())).toHaveLength(pages);
    expect(setLog.filter((t) => t === VERDICT_PAGE_SLOT_SET.trim())).toHaveLength(pages);
    expect(setLog.filter((t) => t === VERDICT_PAGE.trim())).toHaveLength(0);
    // The key read and its verdict share one transaction: nothing but the verdict between them.
    const at = setLog.indexOf(SLOT_KEYS_PAGE.trim());
    expect(setLog[at + 1]).toBe(VERDICT_PAGE_SLOT_SET.trim());
    expect(setLog.slice(0, at).lastIndexOf("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")).toBeGreaterThan(setLog.slice(0, at).lastIndexOf("ROLLBACK"));
    expect(setLog).toContain("SET LOCAL plan_cache_mode = force_custom_plan");
    expect(probeLog).not.toContain("SET LOCAL plan_cache_mode = force_custom_plan");
  });

  test("incomplete or unreadable keys refuse the page before anything of it is written", async () => {
    const s = await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }, { id: "b", rev: 1 }] }]);
    for (const [code, corrupt] of [
      ["export_slot_keys_incomplete", (rows: Record<string, unknown>[]) => [{ keys: (rows[0]!.keys as string[]).slice(1) }]],
      ["export_slot_keys_unreadable", () => [{ keys: "not-an-array" }]],
      ["export_slot_keys_unreadable", () => []],
      ["export_slot_keys_unreadable", () => [{ keys: [1, 2] }]],
    ] as const) {
      const store = scratch();
      await backfillFence(store, A);
      const sqlFake: ExportSql = { async query(text, params) {
        const rows = (await db.query(text, params as unknown[])).rows as Record<string, unknown>[];
        return { rows: text.trim() === SLOT_KEYS_PAGE.trim() ? corrupt(rows) as Record<string, unknown>[] : rows };
      } };
      await expect(exportAcceptedStages({ sql: sqlFake, store, keyRoot: ROOT, dryRun: false, slotRead: "set", nowMs: () => 1_893_542_400_000 })).rejects.toMatchObject({ code });
      expect(await exists(store, s.key + ACCEPTED_SUFFIX)).toBe(false);
      expect(await exists(store, acceptedCompleteKey(ROOT, A.orgId))).toBe(true); // the revocation an execute run starts with, never a completion
      expect(parseAcceptedComplete(await readText(store, acceptedCompleteKey(ROOT, A.orgId)))).toBeNull();
    }
  });

  test("the set statement reads the decisions and the slots once each, with no per-record subplan on either", async () => {
    const seeded: Seeded[] = [];
    for (let i = 0; i < 6; i++) seeded.push(await seed(A, [{ source: "claude", session: `s${i}`, records: [{ id: `r${i}a`, rev: 1 }, { id: `r${i}b`, rev: 1 }] }]));
    const keys = seeded.map((x) => x.key);
    const slotKeys = (await db.query<{ keys: string[] }>(SLOT_KEYS_PAGE, [null, keys])).rows[0]!.keys;
    expect(slotKeys).toHaveLength(12);
    const explain = async (text: string, params: unknown[]) => (await db.query<{ "QUERY PLAN": string }>(`EXPLAIN ${text}`, params)).rows.map((r) => r["QUERY PLAN"]).join("\n");
    const set = await explain(VERDICT_PAGE_SLOT_SET, [null, keys, null, null, slotKeys]);
    expect(set.match(/ on ingest_lazy_native_slots ns/gu)).toHaveLength(1);
    expect(set.match(/ on ingest_lazy_ack_decisions ad/gu)).toHaveLength(1);
    // The slots are filtered by the bound array, not joined row by row.
    expect(set).toMatch(/key_sha256 = ANY \(/u);
    const scanLine = set.split("\n").findIndex((l) => l.includes(" on ingest_lazy_native_slots ns"));
    expect(set.split("\n").slice(0, scanLine + 1).join("\n")).toContain("CTE slots");
    // The default statement still has them inside a subplan of the judged rows.
    const probe = await explain(VERDICT_PAGE, [null, keys, null, null]);
    expect(probe).toMatch(/SubPlan[\s\S]* on ingest_lazy_native_slots ns/u);
  });

  test("options: slotRead is probe or set; ioConcurrency needs set and 1..1000; the setting is tried in a savepoint and a refusal is tolerated once", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    await expect(run(store, { slotRead: "bitmap" as never })).rejects.toThrow("export_slot_read_invalid");
    await expect(run(store, { ioConcurrency: 16 })).rejects.toThrow("export_io_concurrency_invalid");
    await expect(run(store, { slotRead: "set", pageSize: 501 })).rejects.toThrow("export_slot_read_page_size");
    await expect(run(scratch(), { slotRead: "set", pageSize: 500, dryRun: true })).resolves.toMatchObject({ rows: 1 });
    for (const bad of [0, 1001, 1.5, Number.NaN]) await expect(run(store, { slotRead: "set", ioConcurrency: bad })).rejects.toThrow("export_io_concurrency_invalid");
    // A server that refuses the setting: rolled back to the savepoint, said once, the run completes the same.
    const log: string[] = [], lines: string[] = [];
    let refusals = 0;
    const refusing: ExportSql = { async query(text, params) {
      log.push(text.trim());
      if (/^SET LOCAL effective_io_concurrency/u.test(text)) { refusals++; throw Object.assign(new Error("permission denied to set parameter"), { code: "42501" }); }
      return { rows: (await db.query(text, params as unknown[])).rows as Record<string, unknown>[] };
    } };
    const summary = await exportAcceptedStages({ sql: refusing, store, keyRoot: ROOT, dryRun: true, slotRead: "set", ioConcurrency: 32, nowMs: () => 1_893_542_400_000, progress: (l) => lines.push(l), progressEvery: 0 });
    expect(summary).toMatchObject({ rows: 1, live: 1, failed: 0 });
    expect(refusals).toBe(1);
    expect(log.filter((t) => t === "SAVEPOINT export_io")).toHaveLength(1);
    expect(log.filter((t) => t === "ROLLBACK TO SAVEPOINT export_io")).toHaveLength(1);
    expect(log[log.indexOf("SAVEPOINT export_io") + 1]).toBe("SET LOCAL effective_io_concurrency = 32");
    expect(lines.filter((l) => l === EXPORT_IO_CONCURRENCY_REFUSED)).toHaveLength(1);
    // Without ioConcurrency the server's setting is never touched.
    const plain: string[] = [];
    await run(scratch(), { slotRead: "set", dryRun: true }, plain);
    expect(plain.some((t) => /effective_io_concurrency|SAVEPOINT/u.test(t))).toBe(false);
  });

  test("the CLI flags: --slot-read probe|set and --io-concurrency (set only)", () => {
    const base = ["--dry-run", "--bucket", "my-bucket"];
    expect(parseExportArgs(base)).toMatchObject({ slotRead: "probe" });
    expect(parseExportArgs(base)).not.toHaveProperty("ioConcurrency");
    expect(parseExportArgs([...base, "--slot-read", "set", "--io-concurrency", "32"])).toMatchObject({ slotRead: "set", ioConcurrency: 32 });
    expect(() => parseExportArgs([...base, "--slot-read", "fast"])).toThrow("--slot-read must be probe or set");
    expect(() => parseExportArgs([...base, "--io-concurrency", "32"])).toThrow("--io-concurrency is only for --slot-read set");
    expect(() => parseExportArgs([...base, "--slot-read", "set", "--io-concurrency", "0"])).toThrow();
  });

  test("the CLI page size is mode-specific and reaches the exporter valid: set omitted/500 pass, 501 refused at parsing; probe keeps 1000", async () => {
    const base = ["--dry-run", "--bucket", "my-bucket"];
    expect(parseExportArgs(base).pageSize).toBe(1_000);                                       // probe default unchanged
    expect(parseExportArgs([...base, "--page-size", "5000"]).pageSize).toBe(5_000);           // probe: the exporter's real cap
    expect(() => parseExportArgs([...base, "--page-size", "5001"])).toThrow("--page-size must be an integer in [1, 5000]");
    expect(parseExportArgs([...base, "--slot-read", "set"]).pageSize).toBe(500);              // flag only: a valid default
    expect(parseExportArgs([...base, "--slot-read", "set", "--page-size", "500"]).pageSize).toBe(500);
    expect(() => parseExportArgs([...base, "--slot-read", "set", "--page-size", "501"])).toThrow("--page-size must be an integer in [1, 500]");
    // Through the CLI-to-export boundary: what the parser returns for set is accepted by the exporter (it gets past
    // the export_slot_read_page_size check and runs).
    const store = scratch();
    await backfillFence(store, A);
    await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    for (const extra of [[], ["--page-size", "500"]]) {
      const a = parseExportArgs([...base, "--slot-read", "set", ...extra]);
      await expect(run(store, { slotRead: a.slotRead, pageSize: a.pageSize })).resolves.toBeDefined();
    }
    await expect(run(store, { slotRead: "set", pageSize: 501 })).rejects.toThrow("export_slot_read_page_size");
    // Probe through the same boundary: 5000 parses and runs; 5001 is refused by both.
    const probe = parseExportArgs([...base, "--page-size", "5000"]);
    await expect(run(store, { slotRead: probe.slotRead, pageSize: probe.pageSize })).resolves.toBeDefined();
    await expect(run(store, { pageSize: 5_001 })).rejects.toThrow("export_page_size_invalid");
  });

  test("ioConcurrency: only a refusal of the setting itself is tolerated; a cancellation or a failed RELEASE propagates", async () => {
    const store = scratch();
    await backfillFence(store, A);
    await seed(A, [{ source: "claude", session: "s1", records: [{ id: "a", rev: 1 }] }]);
    const failing = (code: string, on: RegExp): ExportSql => ({ query: async (text, params) => {
      if (on.test(text)) throw Object.assign(new Error("injected"), { code });
      return { rows: (await db.query(text, params as unknown[])).rows as Record<string, unknown>[] };
    } });
    for (const [code, on] of [["57014", /^SET LOCAL effective_io_concurrency/u], ["08006", /^SET LOCAL effective_io_concurrency/u],
      ["25P02", /^RELEASE SAVEPOINT export_io/u],
      // A refusal code is tolerated on the SET only: the same 42501 on the RELEASE propagates.
      ["42501", /^RELEASE SAVEPOINT export_io/u]] as Array<[string, RegExp]>) {
      await expect(exportAcceptedStages({ sql: failing(code, on), store, keyRoot: ROOT, dryRun: true, slotRead: "set", ioConcurrency: 8,
        nowMs: () => 1_893_542_400_000, progressEvery: 0 })).rejects.toMatchObject({ code });
    }
    for (const code of ["42501", "22023", "55P02"]) {                                          // tolerated once
      await expect(exportAcceptedStages({ sql: failing(code, /^SET LOCAL effective_io_concurrency/u), store, keyRoot: ROOT, dryRun: true,
        slotRead: "set", ioConcurrency: 8, nowMs: () => 1_893_542_400_000, progressEvery: 0 })).resolves.toBeDefined();
    }
  });
});
