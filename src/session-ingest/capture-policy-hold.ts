/**
 * "Share only new sessions" (capture policy `sharing_mode: new`, relay-control docs/capture-policy.md) as a verdict
 * per session, judged where every upload path meets: deliverPrepared (deliver.ts), after the claim and the deletion
 * filter, before anything is written. The synchronous route, HTTP-queued admissions, presigned direct uploads (the
 * admission consumer) and log-mode materialization all pass through it.
 *
 * Why per session and not per batch: a refused batch either stalls the Desktop upload queue (a build that blocks its
 * job on 422) or is bisected around the one `session` record that carries the start time, after which the rest of
 * that session's records (events, tool calls, history) were accepted and stored. So the old batch-level 422
 * `capture_policy_session_predates_policy` neither enforced the policy nor kept uploads moving.
 *
 * The judgment: a session predates the policy when the start Desktop recorded for it at capture (a `session` upsert's
 * `first_activity_ms`) is earlier than the organization's `sharing_mode_since`. Never the arrival time: an offline
 * laptop, or a batch retried after the policy was saved, arrives late with its true start.
 *
 *   - start known, at or after since: verdict `new`; the session's records are stored as before.
 *   - start known, before since: verdict `withheld`; its records are acknowledged and never stored, in this batch and
 *     every later one (a later batch need not carry a `session` record).
 *   - no verdict and no start in this batch: Desktop can send a session's events before the record that carries its
 *     start (relayhistory ingests history rows apart from the session row and sets first_activity_ms after the events),
 *     so the records are HELD: written to this session's hold area, acknowledged, and not stored. Once the start
 *     arrives the hold is released through deliverPrepared as an internal batch (`new`) or deleted (`withheld`). A
 *     hold whose start never arrives is deleted after the hold TTL: fail closed.
 *
 * A verdict is written once (create-only) per (tenant, session, since), so a replica race settles on the first one,
 * and it stands while the policy keeps that `since`. A later record claiming an earlier start is logged
 * (`start_moved`), not acted on. Only `enforce` writes verdicts or holds; `report` judges read-only and logs.
 * Relay turns (TURN_ORIGIN_ID) are not captured sessions and are never judged; records with no session ride along.
 *
 * Verdicts and holds are session data: deliver writes them under its session-write guard (`withSessionWrites`, the
 * operator erase fence), as it writes transcripts, so an erase that is running or already recorded refuses them.
 *
 * Layout (capture-policy-layout.ts), inside the organization's own prefix (removing that prefix removes it with
 * everything else): a session erase (selfhost-eraser.ts) removes the session's directory under every user, and a user
 * erase (user-erase.ts) the user's directory. Every object also names its source and session and is checked on read.
 *
 * Held records are scrubbed at rest exactly as an admission inbox object is (async-admission.ts encodeInbox), and
 * scrubbed again when released and written, as an inbox's records are.
 *
 * Logging: counts and closed outcome codes only, never a session id, record id or payload.
 */
import { createHash } from "node:crypto";
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { scrubRecords } from "@rhc/lib/scrub-engine/index.ts";
import { isObjectStoreError, objectKey, readAll, type ObjectStore } from "../shared/vendor.ts";
import { CAPTURE_POLICY_LAYOUT, capturePolicySessionDir, HOLD_DIR, VERDICT_DIR } from "./capture-policy-layout.ts";
import type { LedgerTenant } from "./ledger.ts";
import { fitForScrub } from "./oversize.ts";
import { TURN_ORIGIN_ID } from "./turns.ts";
import { SHEPHERD_ORIGIN } from "./shepherd-request.ts";
import { AdmissionRefused, assertNoLaterPrivacyControl, witnessPrivacyJournal } from "./async-admission.ts";
import { DELIVERY_KINDS, DeliveryError } from "./vendor/delivery/delivery-contracts.ts";
import { digest, type PreparedDelivery, type PreparedDeliveryRecord } from "./vendor/delivery/prepare.ts";

const LAYOUT = CAPTURE_POLICY_LAYOUT;
const HOLD_KIND = "capture-policy-hold";
const VERDICT_KIND = "capture-policy-verdict";
/** Default and bounds of RELAYHISTORY_SELFHOST_CAPTURE_POLICY_HOLD_HOURS. */
export const DEFAULT_HOLD_HOURS = 72;
export const MAX_HOLD_HOURS = 336;
/** How often one process sweeps one organization's holds (released, expired, or freed by a policy change). */
export const SWEEP_EVERY_MS = 10 * 60_000;
const VERDICT_CACHE_MAX = 20_000;
/** Log routes (shared/log.ts allowlist: route, outcome, count, capture_policy_mode, error_name, reason). */
const VERDICT_ROUTE = "ingest.capture_policy";
const HOLD_ROUTE = "ingest.capture_policy_hold";
const HEX64 = /^[0-9a-f]{64}$/;

export type CapturePolicyMode = "report" | "enforce";
export type Verdict = "new" | "withheld";

/** Process-wide: where verdicts and holds live, and the caches. One per ingest process. */
export interface CapturePolicyRuntime {
  store: ObjectStore;
  keyRoot: string;
  holdTtlMs: number;
  nowMs: () => number;
  log: (fields: Record<string, unknown>) => void;
  /** Written verdicts only (they never change for their since); a miss is read from the store. */
  verdicts: Map<string, Verdict>;
  /** Last sweep start per organization. */
  sweptAt: Map<string, number>;
}

export function capturePolicyRuntime(input: { store: ObjectStore; keyRoot: string; holdHours?: number; nowMs?: () => number; log: (fields: Record<string, unknown>) => void }): CapturePolicyRuntime {
  const hours = input.holdHours ?? DEFAULT_HOLD_HOURS;
  if (!Number.isSafeInteger(hours) || hours < 1 || hours > MAX_HOLD_HOURS) throw new Error(`capture policy hold must be 1 to ${MAX_HOLD_HOURS} hours`);
  return { store: input.store, keyRoot: input.keyRoot, holdTtlMs: hours * 3_600_000, nowMs: input.nowMs ?? Date.now, log: input.log, verdicts: new Map(), sweptAt: new Map() };
}

/** RELAYHISTORY_SELFHOST_CAPTURE_POLICY_HOLD_HOURS: unset or "" = the default; anything else must be 1..336. */
export function holdHoursFromEnv(raw: string | undefined): number {
  const v = (raw ?? "").trim();
  if (v === "") return DEFAULT_HOLD_HOURS;
  if (!/^[1-9][0-9]{0,2}$/.test(v) || Number(v) > MAX_HOLD_HOURS)
    throw new Error(`RELAYHISTORY_SELFHOST_CAPTURE_POLICY_HOLD_HOURS must be an integer from 1 to ${MAX_HOLD_HOURS}`);
  return Number(v);
}

/**
 * One delivery's capture policy, on DeliverDeps. `sinceMs` undefined: the caller's policy does not restrict uploads
 * to new sessions (no `new`, `new` with no saved time, or an override role); nothing is judged and the sweep only
 * expires holds. `release` stores a released hold: deliverPrepared with the caller's deps, this gate, and
 * `privacyGate` as its admissionGate (a reset or re-enable completed after the hold refuses it; the hold is deleted).
 */
export interface CapturePolicyGate {
  runtime: CapturePolicyRuntime;
  mode: CapturePolicyMode;
  sinceMs?: number;
  release: (tenant: LedgerTenant, prepared: PreparedDelivery, privacyGate: () => Promise<void>) => Promise<void>;
}

/**
 * The deliver flags a released hold is stored with beyond the caller's deps: a hold of a shepherd batch keeps the
 * shepherd log-mode guard (deliver.ts `guardLog`) its original delivery is written with, so a release never claims or
 * commits into a stream in log mode. Decided by the hold's own origin, since a sweep releases other batches' holds.
 */
export const releaseFlags = (released: Pick<PreparedDelivery, "originId">): { guardLog?: true } =>
  released.originId === SHEPHERD_ORIGIN ? { guardLog: true } : {};

/** Whether this gate holds and writes verdicts (it judges at all only with a since). */
export const enforcing = (gate: CapturePolicyGate | undefined): gate is CapturePolicyGate & { sinceMs: number } =>
  gate !== undefined && gate.mode === "enforce" && gate.sinceMs !== undefined;

/** The (source, session) pair key deliver.ts uses. */
const pairKey = (source: string, sessionId: string) => JSON.stringify([source, sessionId]);
const sha = (s: string) => createHash("sha256").update(s).digest("hex");
const batchHash = (originId: string, batchId: string) => sha(JSON.stringify(["capture-policy-batch-v1", originId, batchId])).slice(0, 32);

/** A session's directory of one kind for this tenant's user, ending in `/`. */
function sessionDir(rt: Pick<CapturePolicyRuntime, "keyRoot">, kind: typeof VERDICT_DIR | typeof HOLD_DIR, tenant: LedgerTenant, source: string, sessionId: string): string {
  return capturePolicySessionDir(rt.keyRoot, kind, tenant.orgId, tenant.workspaceId, tenant.userId, source, sessionId);
}

const verdictKey = (rt: CapturePolicyRuntime, tenant: LedgerTenant, source: string, sessionId: string, sinceMs: number) =>
  `${sessionDir(rt, VERDICT_DIR, tenant, source, sessionId)}since=${sinceMs}.json`;
const cacheKey = (tenant: LedgerTenant, source: string, sessionId: string, sinceMs: number) =>
  JSON.stringify([tenant.orgId, tenant.workspaceId, tenant.userId, source, sessionId, sinceMs]);

const isObj = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);

async function readBytes(store: ObjectStore, key: string): Promise<Uint8Array | undefined> {
  try { return await readAll((await store.getObject(objectKey(key))).body); }
  catch (error) { if (isObjectStoreError(error) && error.code === "not_found") return undefined; throw error; }
}

async function readVerdict(rt: CapturePolicyRuntime, tenant: LedgerTenant, source: string, sessionId: string, sinceMs: number): Promise<Verdict | undefined> {
  const ck = cacheKey(tenant, source, sessionId, sinceMs);
  const cached = rt.verdicts.get(ck);
  if (cached) return cached;
  const bytes = await readBytes(rt.store, verdictKey(rt, tenant, source, sessionId, sinceMs));
  if (!bytes) return undefined;
  let doc: unknown;
  try { doc = JSON.parse(new TextDecoder().decode(bytes)); } catch { doc = undefined; }
  // Unreadable, or another session's (a hash collision): no verdict here. Withhold-or-hold follows, never a store.
  if (!isObj(doc) || doc.v !== 1 || doc.kind !== VERDICT_KIND || doc.source !== source || doc.sessionId !== sessionId || doc.sinceMs !== sinceMs ||
      (doc.verdict !== "new" && doc.verdict !== "withheld")) {
    rt.log({ route: VERDICT_ROUTE, outcome: "verdict_unreadable", count: 1 });
    return "withheld";
  }
  remember(rt, ck, doc.verdict);
  return doc.verdict;
}

function remember(rt: CapturePolicyRuntime, ck: string, verdict: Verdict) {
  if (rt.verdicts.size >= VERDICT_CACHE_MAX) rt.verdicts.delete(rt.verdicts.keys().next().value!);
  rt.verdicts.set(ck, verdict);
}

/** Create-once: the first verdict written for (tenant, session, since) is the verdict. */
async function writeVerdict(rt: CapturePolicyRuntime, tenant: LedgerTenant, source: string, sessionId: string, sinceMs: number, verdict: Verdict, firstActivityMs: number): Promise<{ verdict: Verdict; written: boolean }> {
  const body = new TextEncoder().encode(JSON.stringify({ v: 1, kind: VERDICT_KIND, source, sessionId, sinceMs, verdict, firstActivityMs, atMs: rt.nowMs() }));
  try {
    await rt.store.put(objectKey(verdictKey(rt, tenant, source, sessionId, sinceMs)), body, { ifNoneMatch: true, contentType: "application/json" });
  } catch (error) {
    if (!(isObjectStoreError(error) && error.code === "already_exists")) throw error;
    const winner = await readVerdict(rt, tenant, source, sessionId, sinceMs);
    return { verdict: winner ?? "withheld", written: false };
  }
  remember(rt, cacheKey(tenant, source, sessionId, sinceMs), verdict);
  return { verdict, written: true };
}

/** The earliest finite start any `session` upsert of the batch claims per session. */
function claimedStarts(records: readonly Pick<PreparedDeliveryRecord, "kind" | "operation" | "source" | "session_id" | "payload">[]) {
  const named = new Map<string, { source: string; sessionId: string; startMs?: number }>();
  for (const r of records) {
    if (typeof r.session_id !== "string" || r.session_id === "") continue;
    const k = pairKey(r.source, r.session_id);
    const entry = named.get(k) ?? { source: r.source, sessionId: r.session_id };
    const started = r.kind === "session" && r.operation === "upsert" && isObj(r.payload) ? r.payload.first_activity_ms : undefined;
    if (typeof started === "number" && Number.isSafeInteger(started) && started >= 0)
      entry.startMs = entry.startMs === undefined ? started : Math.min(entry.startMs, started);
    named.set(k, entry);
  }
  return named;
}

/**
 * Runs `work` (the writes of a verdict or a hold) under the delivery's session-write guard (deliver.ts
 * `withSessionWrites`, the operator erase fence) for exactly the sessions it writes, so an erase that is running or
 * already recorded refuses them as it refuses the batch's transcript writes, and a verdict or hold never recreates
 * an erased session's data. Absent: no guard is configured.
 */
export type SessionWrites = <T>(sessions: [string, string][], work: () => Promise<T>) => Promise<T>;

export interface CapturePolicyJudgement {
  /** Pair keys (deliver.ts `pair`) whose records are acknowledged and not stored. */
  withheld: Set<string>;
  /** Pair keys whose records go to the hold area (enforce only). */
  held: Map<string, { source: string; sessionId: string }>;
  /** Sessions whose verdict this batch decided or found, to settle their holds after the commit. */
  settle: Map<string, { source: string; sessionId: string; verdict: Verdict }>;
}

const EMPTY = (): CapturePolicyJudgement => ({ withheld: new Set(), held: new Map(), settle: new Map() });

/**
 * The verdict for every session the batch names, except `skip` (sessions the deletion fence drops anyway). Report
 * mode reads and writes nothing (no store call, so it costs nothing on a deployment that only watches) and returns
 * an empty judgement; it logs, by the starts the batch itself carries, what enforce would decide. The verdicts it
 * decides are written under `guard`.
 */
export async function judgeBatch(gate: CapturePolicyGate, tenant: LedgerTenant, prepared: Pick<PreparedDelivery, "originId" | "records">, skip: ReadonlySet<string>, guard?: SessionWrites): Promise<CapturePolicyJudgement> {
  const out = EMPTY();
  const since = gate.sinceMs;
  if (since === undefined || prepared.originId === TURN_ORIGIN_ID) return out;
  const rt = gate.runtime;
  const counts: Record<string, number> = {};
  const count = (outcome: string) => { counts[outcome] = (counts[outcome] ?? 0) + 1; };
  const flush = () => {
    for (const [outcome, sessions] of Object.entries(counts))
      if (outcome !== "new") rt.log({ route: VERDICT_ROUTE, outcome, count: sessions, capture_policy_mode: gate.mode });
  };
  if (gate.mode !== "enforce") {
    for (const [k, s] of claimedStarts(prepared.records))
      if (!skip.has(k)) count(s.startMs === undefined ? "start_unknown" : s.startMs >= since ? "new" : "session_predates");
    flush();
    return out;
  }
  // Read every verdict first; the verdicts this batch decides are then written together, under the session-write guard.
  const decide: [string, { source: string; sessionId: string; startMs: number }][] = [];
  for (const [k, s] of claimedStarts(prepared.records)) {
    if (skip.has(k)) continue;
    const verdict = await readVerdict(rt, tenant, s.source, s.sessionId, since);
    if (verdict) {
      if (verdict === "new" && s.startMs !== undefined && s.startMs < since) count("start_moved");
      count(verdict === "new" ? "new" : "withheld");
      if (verdict === "withheld") out.withheld.add(k);
    } else if (s.startMs !== undefined) {
      decide.push([k, { source: s.source, sessionId: s.sessionId, startMs: s.startMs }]);
    } else {
      count("start_unknown");
      out.held.set(k, s);
    }
  }
  if (decide.length) {
    const writeAll = async () => {
      for (const [k, s] of decide) {
        const w = await writeVerdict(rt, tenant, s.source, s.sessionId, since, s.startMs >= since ? "new" : "withheld", s.startMs);
        // Only the writer settles holds of batches before it; a hold written after its listing settles itself (writeHolds).
        if (w.written) out.settle.set(k, { ...s, verdict: w.verdict });
        count(w.verdict === "new" ? "new" : "session_predates");
        if (w.verdict === "withheld") out.withheld.add(k);
      }
    };
    await (guard ? guard(decide.map(([, s]) => [s.source, s.sessionId] as [string, string]), writeAll) : writeAll());
  }
  flush();
  return out;
}

// ---- holds ----

interface HoldHeader {
  v: 1;
  kind: typeof HOLD_KIND;
  tenant: LedgerTenant;
  originId: string;
  batchId: string;
  source: string;
  sessionId: string;
  heldAtMs: number;
  /** The user's privacy journal seq read before the batch's admission check (async-admission.ts). */
  journalSeq: number;
  /** [record_id, revision_id, revision, digest, kind, operation] per line, in batch order. */
  records: [string, string, number, string, string, string][];
}

function encodeHold(header: HoldHeader, records: readonly PreparedDeliveryRecord[]): Uint8Array {
  // Scrubbed at rest, as encodeInbox does; scrubbed again when released and written.
  const body = records.map((r) => JSON.stringify({ p: fitForScrub(r).payload })).join("\n") + "\n";
  const scrubbed = new TextDecoder().decode(scrubRecords(new TextEncoder().encode(body)).scrubbed);
  return zstdCompressSync(new TextEncoder().encode(JSON.stringify(header) + "\n" + scrubbed));
}

/** A hold object back to its header and records, or null when it is not a well-formed hold of this session dir. */
function decodeHold(bytes: Uint8Array): { header: HoldHeader; records: PreparedDeliveryRecord[] } | null {
  let text: string;
  try { text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(zstdDecompressSync(bytes)); } catch { return null; }
  const lines = text.split("\n").filter((l) => l.length > 0);
  let h: Record<string, unknown>;
  try { h = JSON.parse(lines[0] ?? ""); } catch { return null; }
  if (!isObj(h) || h.v !== 1 || h.kind !== HOLD_KIND || !isObj(h.tenant) || typeof h.originId !== "string" || typeof h.batchId !== "string" ||
      typeof h.source !== "string" || typeof h.sessionId !== "string" || !Number.isSafeInteger(h.heldAtMs) ||
      !Number.isSafeInteger(h.journalSeq) || (h.journalSeq as number) < 0 || !Array.isArray(h.records) ||
      h.records.length !== lines.length - 1) return null;
  const t = h.tenant as Record<string, unknown>;
  if (typeof t.orgId !== "string" || typeof t.workspaceId !== "string" || typeof t.userId !== "string") return null;
  const records: PreparedDeliveryRecord[] = [];
  for (let i = 0; i < h.records.length; i++) {
    const id = (h.records as unknown[])[i];
    let line: unknown;
    try { line = JSON.parse(lines[i + 1]!); } catch { return null; }
    if (!Array.isArray(id) || id.length !== 6 || !isObj(line)) return null;
    const [record_id, revision_id, revision, recordDigest, kind, operation] = id as unknown[];
    const payload = line.p;
    if (typeof record_id !== "string" || typeof revision_id !== "string" || !Number.isSafeInteger(revision) || typeof recordDigest !== "string" ||
        !HEX64.test(recordDigest) || !DELIVERY_KINDS.includes(kind as never) ||
        !((operation === "delete" && payload === null) || (operation === "upsert" && isObj(payload)))) return null;
    records.push(fitForScrub({ schema_version: 1, origin_id: h.originId, record_id, revision_id, revision, kind, source: h.source, session_id: h.sessionId,
      operation, payload, digest: recordDigest } as unknown as PreparedDeliveryRecord));
  }
  return { header: h as unknown as HoldHeader, records };
}

/**
 * Write the held sessions' records of this batch, one object per session (content-addressed by origin and batch, so a
 * retried batch writes the same key), under `guard`. Called before the commit: a failure fails the delivery, which is
 * retried; a refusal by the guard (an erased session) refuses it.
 */
export async function writeHolds(gate: CapturePolicyGate, tenant: LedgerTenant, prepared: PreparedDelivery, judgement: CapturePolicyJudgement, records: readonly PreparedDeliveryRecord[], journalSeq: number, guard?: SessionWrites): Promise<number> {
  const work: [string, { source: string; sessionId: string }, PreparedDeliveryRecord[]][] = [];
  for (const [k, s] of judgement.held) {
    const mine = records.filter((r) => typeof r.session_id === "string" && pairKey(r.source, r.session_id) === k);
    if (mine.length) work.push([k, s, mine]);
  }
  if (work.length === 0) return 0;
  const writeAll = () => writeHeld(gate, tenant, prepared, judgement, work, journalSeq);
  return guard ? guard(work.map(([, s]) => [s.source, s.sessionId] as [string, string]), writeAll) : writeAll();
}

async function writeHeld(gate: CapturePolicyGate, tenant: LedgerTenant, prepared: PreparedDelivery, judgement: CapturePolicyJudgement,
  work: [string, { source: string; sessionId: string }, PreparedDeliveryRecord[]][], journalSeq: number): Promise<number> {
  const rt = gate.runtime;
  let written = 0;
  for (const [k, s, mine] of work) {
    const header: HoldHeader = { v: 1, kind: HOLD_KIND, tenant: { orgId: tenant.orgId, workspaceId: tenant.workspaceId, userId: tenant.userId },
      originId: prepared.originId, batchId: prepared.batchId, source: s.source, sessionId: s.sessionId, heldAtMs: rt.nowMs(), journalSeq,
      records: mine.map((r) => [r.record_id, r.revision_id, r.revision, r.digest, r.kind, r.operation]) };
    const key = `${sessionDir(rt, HOLD_DIR, tenant, s.source, s.sessionId)}b=${batchHash(prepared.originId, prepared.batchId)}.json.zst`;
    await rt.store.put(objectKey(key), encodeHold(header, mine), { contentType: "application/zstd" });
    written++;
    // A verdict written by a concurrent batch between this batch's read and this hold: settle it here, or nobody will.
    if (gate.sinceMs !== undefined) {
      rt.verdicts.delete(cacheKey(tenant, s.source, s.sessionId, gate.sinceMs));
      const verdict = await readVerdict(rt, tenant, s.source, s.sessionId, gate.sinceMs);
      if (verdict) judgement.settle.set(k, { ...s, verdict });
    }
  }
  if (written > 0) rt.log({ route: VERDICT_ROUTE, outcome: "held", count: written, capture_policy_mode: gate.mode });
  return written;
}

/** Every key under `dir` (which ends in `/`): listed by the slash-free prefix, kept only on the `/` boundary. */
async function listKeys(store: ObjectStore, dir: string): Promise<string[]> {
  const out: string[] = [];
  let cursor: string | undefined;
  do {
    const page = await store.list(objectKey(dir.replace(/\/+$/, "")), cursor);
    out.push(...page.items.map((i) => String(i.key)).filter((k) => k.startsWith(dir)));
    cursor = page.nextCursor;
  } while (cursor);
  return out;
}

/** The internal batch a hold is released as: its own id, digest and content-addressed receipt (async-admission.ts). */
async function releaseBatch(tenant: LedgerTenant, header: HoldHeader, records: PreparedDeliveryRecord[]): Promise<PreparedDelivery> {
  const batchId = `cph_${sha(JSON.stringify(["capture-policy-release-v1", header.originId, header.batchId, header.source, header.sessionId]))}`;
  const batchDigest = await digest(["capture-policy-release-v1", records.map((r) => [r.revision_id, r.digest])]);
  const receiptId = "rhr_" + await digest(["relayhistory-receipt-v1", tenant.orgId, tenant.workspaceId, header.originId, batchId, batchDigest]);
  return { originId: header.originId, batchId, batchDigest, records,
    receipt: { protocolVersion: 1, receiptId, batchId, acceptedRevisionIds: records.map((r) => r.revision_id), unsupportedRevisionIds: [], acceptanceLevel: "durable" } };
}

/** The privacy-journal seq to record with this batch's holds: read once, before its admission check. */
export async function holdJournalSeq(gate: CapturePolicyGate, tenant: LedgerTenant): Promise<number> {
  return witnessPrivacyJournal(gate.runtime.store, gate.runtime.keyRoot, tenant);
}

/**
 * Release (`new`) or delete (`withheld`) one hold object. A release the receiver refuses for good (a reset or
 * re-enable after the hold: delivery_privacy_superseded; a conflict) deletes the hold; a retryable failure throws and
 * leaves it for the sweep.
 */
async function settleHold(gate: CapturePolicyGate, key: string, action: "release" | "delete"): Promise<string> {
  const rt = gate.runtime;
  let outcome: string = action === "release" ? "released" : "withheld";
  if (action === "release") {
    const bytes = await readBytes(rt.store, key);
    if (!bytes) return "gone";
    const hold = decodeHold(bytes);
    if (!hold) outcome = "hold_unreadable"; // cannot be stored safely: fail closed
    else {
      const { header } = hold;
      try {
        await gate.release(header.tenant, await releaseBatch(header.tenant, header, hold.records),
          () => assertNoLaterPrivacyControl(rt.store, rt.keyRoot, header.tenant, header.journalSeq, rt.nowMs()));
      } catch (error) {
        if (error instanceof AdmissionRefused) outcome = error.code;
        else if (error instanceof DeliveryError && error.status !== 503 && error.status !== 429) outcome = "release_refused";
        else throw error;
      }
    }
  }
  await rt.store.delete(objectKey(key));
  rt.log({ route: HOLD_ROUTE, outcome, count: 1 });
  return outcome;
}

/**
 * After the batch's commit: release or delete the holds of the sessions it decided. Best effort; whatever fails is
 * left for the sweep (a released hold is an idempotent internal batch, so a repeat is a replay).
 */
export async function settleJudged(gate: CapturePolicyGate, tenant: LedgerTenant, judgement: CapturePolicyJudgement): Promise<void> {
  for (const s of judgement.settle.values()) {
    try {
      for (const key of await listKeys(gate.runtime.store, sessionDir(gate.runtime, HOLD_DIR, tenant, s.source, s.sessionId)))
        await settleHold(gate, key, s.verdict === "new" ? "release" : "delete");
    } catch (error) {
      gate.runtime.log({ route: HOLD_ROUTE, outcome: "settle_failed", error_name: error instanceof Error ? error.name : "unknown" });
    }
  }
}

const HOLD_KEY = /\/ws=[^/]+\/u=[0-9a-f]{32}\/s=[0-9a-f]{32}\/b=[0-9a-f]{32}\.json\.zst$/;

/**
 * At most once per SWEEP_EVERY_MS per organization and process, every hold of the organization (all workspaces and
 * users; each hold names its own tenant):
 *   - past the hold TTL: deleted (fail closed), whoever triggered the sweep;
 *   - only when the triggering caller's policy is `enforce` with a since: released or deleted by the session's
 *     verdict under that since, when one exists.
 * A caller whose policy names no new-session restriction never releases a hold: introspection serves an override
 * role (owner/admin) no sharing mode, so "no restriction" from one caller is not the organization's answer for
 * another member's sessions. A hold left by an earlier `new` policy is therefore settled when its session's start
 * arrives under a later `new` (holds are per session, not per since), or it expires. `gate.release` stores with the
 * triggering delivery's deps, which carry no per-user state.
 */
export async function sweepHolds(gate: CapturePolicyGate, orgId: string, opts: { force?: boolean } = {}): Promise<void> {
  const rt = gate.runtime;
  const now = rt.nowMs();
  if (!opts.force && now - (rt.sweptAt.get(orgId) ?? -Infinity) < SWEEP_EVERY_MS) return;
  rt.sweptAt.set(orgId, now);
  const counts: Record<string, number> = {};
  try {
    for (const key of await listKeys(rt.store, `${rt.keyRoot}/${orgId}/${HOLD_DIR}/${LAYOUT}/`)) {
      if (!HOLD_KEY.test(key)) continue;
      try {
        const bytes = await readBytes(rt.store, key);
        if (!bytes) continue;
        const hold = decodeHold(bytes);
        if (!hold || hold.header.tenant.orgId !== orgId) { await rt.store.delete(objectKey(key)); counts.hold_unreadable = (counts.hold_unreadable ?? 0) + 1; continue; }
        const { header } = hold;
        if (now - header.heldAtMs > rt.holdTtlMs) { await rt.store.delete(objectKey(key)); counts.expired = (counts.expired ?? 0) + 1; continue; }
        if (gate.mode !== "enforce" || gate.sinceMs === undefined) continue;
        const verdict = await readVerdict(rt, header.tenant, header.source, header.sessionId, gate.sinceMs);
        if (verdict === "new") { const o = await settleHold(gate, key, "release"); counts[o] = (counts[o] ?? 0) + 1; }
        else if (verdict === "withheld") { await rt.store.delete(objectKey(key)); counts.withheld = (counts.withheld ?? 0) + 1; }
      } catch (error) {
        counts.sweep_failed = (counts.sweep_failed ?? 0) + 1;
        rt.log({ route: HOLD_ROUTE, outcome: "sweep_failed", error_name: error instanceof Error ? error.name : "unknown" });
      }
    }
  } catch (error) {
    rt.sweptAt.delete(orgId);
    rt.log({ route: HOLD_ROUTE, outcome: "sweep_list_failed", error_name: error instanceof Error ? error.name : "unknown" });
    return;
  }
  for (const [outcome, holds] of Object.entries(counts)) if (outcome !== "sweep_failed") rt.log({ route: HOLD_ROUTE, outcome, count: holds, reason: "sweep" });
}
