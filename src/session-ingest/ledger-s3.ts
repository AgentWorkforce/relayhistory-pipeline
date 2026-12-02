/**
 * The upload ledger in S3 (decision 0005, docs/decisions/0005-s3-native-upload-ledger.md): the same
 * `Ledger` decisions `ledger-sql.ts` makes in Postgres, for INLINE acceptance only, with zero SQL. It is
 * behind INGEST_LEDGER=s3 (default sql), and only the upload-admission consumer runs it.
 *
 * Every per-user object sits under the per-user admission directory (async-admission.ts `admissionUserDir`,
 * the one that holds `privacy-journal.json`), which is never desktop-writable:
 *
 *   ledger/batches/o=<h(origin)>/b=<h(batchId)>.json    the batch record: create-only claim,
 *       {v, originId, batchId, digest, receiptId, state, claimToken, fenceVersion, fenceInstance, resets, epochs}
 *       pending -> committed with If-Match. Same digest committed: replay. Same digest pending: resume
 *       (a new claim token and fence snapshot, If-Match). Other digest: batch_conflict.
 *   ledger/revisions/o=<h(origin)>/r=<shard>.json   the revision index, PER ORIGIN (as ingest_record_revisions'
 *       key (org, ws, origin, record_id) and the reader's per-origin fold), sharded 4096 ways by sha256(recordId)
 *       (REVISION_SHARDS; three hex digits, so a superseded two-digit shard never shares a key):
 *       {v, originId, shard, records: {<recordId>: [revision, revisionId, digest, sessionKey | null, epoch, resets]}}
 *       Each entry carries the session it was written under and that session's generation, so a disable or a
 *       reset forgets it without rewriting it (IndexEntry). Read at claim (an equal or lower stored revision of
 *       the same record id, from ANY session of the origin, is `stale`, relayhistory-cloud #250); merged at
 *       commit with If-Match (max wins, an equal revision keeps the stored entry), retried on a lost CAS.
 *   ledger/owners/o=<h(origin)>/s=<sessionKey>.json   the session's ownership stub (ingest_session_ownership):
 *       {v, originId, source, sessionId, epoch, resets}, registered at CLAIM, before any canonical write, so a
 *       reset that lands mid-flight lists the session and tombstones it.
 *   upload-fences.json   the fence: {v, instance, version, resets, resetsCompleted, lastResetAtMs, deleted: {<origin>: [[source,
 *       sessionId]...]}, epochs: {<origin>: {<sessionKey>: n}}, resetRequests: {<requestId>: n | null}, ordered?}
 *       edited with If-Match by every selection, reset and ordered control. Unreadable: a retry, never empty.
 *       Created only by `newFence` (a random instance id), changed only by `applyFenceChange`'s rules.
 *   ledger/rearm/o=<h(origin)>/<sessionKey>.json   the re-arm marker for the eraser (RearmDoc):
 *       {v, originId, source, sessionId, machineId, atMs}. Created by the first re-arm; every later re-arm of the
 *       session RE-ARMS it (If-Match, atMs strictly later), so its content changes and the sweeper erases again.
 *   ledger/rearm/o=<h(origin)>/<sessionKey>.done/<h(marker bytes)>.json   the sweeper's completion record for one
 *       marker content (rearm-sweeper.ts RearmDoneDoc), create-only. Nothing here deletes a marker.
 *
 * And the fence-authority markers, written by an operator (never by this code):
 *
 *   <keyRoot>/.ledger/fence-authority/<org>.json   FenceAuthorityDoc + orgId, read first for the claim's org.
 *   <keyRoot>/.ledger/fence-authority.json         FenceAuthorityDoc, the deployment-wide fallback (after the
 *       full backfill). With `fenceAuthority: "required"`, a claim admits only when its org's marker is valid,
 *       or its org has no marker and the deployment-wide one is valid. An invalid or mismatched per-org marker
 *       refuses that org outright. Otherwise every claim is a retry (`ledger_fence_authority_missing`), never an
 *       admit. Kill switch: docs/selfhost-composition.md ("Stopping admission").
 *
 * h(x) = sha256(x) hex [0:32]. sessionKey = sessionKeyHash(source, sessionId) = h(JSON.stringify([source, sessionId])).
 *
 * Mirrors sessions.ingest_claim_batch_mode (canonical) and sessions.ingest_commit_batch
 * (supabase/migrations/20261105050010_operator_session_erase_fence_check.sql):
 *
 *   claim   batch record (replay / batch_conflict) -> fence (deleted) -> revision indexes of the live
 *           records (stale, in-batch revision reuse = revision_conflict) -> ownership stubs of the live
 *           sessions, then the fence again (moved: claim again) -> the batch record, committed at once when
 *           nothing needs writing (replay_fast).
 *   commit  fence (what changed since the claim's snapshot) -> re-arm markers for the fenced sessions ->
 *           merge the written revisions of the others, stamped with the claim's generation (IndexEntry: a
 *           disable or reset since makes them stale at once) -> batch record committed. A fenced
 *           session the fence no longer deletes (a re-enable since the claim) is
 *           `ledger_attempt_superseded`, as SQL's `invalidated`: the retry claims again, and the
 *           consumer's privacy-journal gate decides.
 *
 * Re-arm markers are written before any index merge, so a crash after the merge (whose retry is a
 * replay_fast that skips this commit) never loses one. The index can lag the manifest (a crash between
 * the canonical write and the merge resumes) but never leads it: the merge runs after the canonical write.
 *
 * Nothing here deletes or rewrites an index to forget it: a disable bumps the session's fence epoch and a reset
 * the user's reset count, which makes every entry of the old generation stale (IndexEntry). A selection is one
 * fence CAS however many sessions it names; a reset also lists and reads the user's ownership stubs once.
 * Errors are LedgerUnavailableError with a code only, never a key.
 *
 * Refused (LedgerUnavailableError, never a fallback): buffered acceptance, the staged fan-out, Babysitter
 * retention, frozen-supabase custody and every source/privacy-authority call, and acquisition grants.
 */
import { discoveryDigest, discoveryKey, discoveryRecordGroup, discoveryRawGroups, validDiscoveryMembership, validCanonical, validDiscoveryIntent, validDiscoveryManifest, validDiscoveryOrdinals, DISCOVERY_MAX_BYTES, DISCOVERY_MAX_MANIFESTS,
  type DiscoveryCanonical, type DiscoveryIntent, type DiscoveryMembership, type CommittedDiscovery } from "./committed-discovery.ts";
import { parseSessionKey } from "../shared/vendor.ts";
import { layoutComponent } from "../shared/layout-component.ts";
import { createHash, randomUUID } from "node:crypto";
import { isObjectStoreError, objectKey, readAll, type ObjectStore, type ObjectVersion } from "../shared/vendor.ts";
import { admissionUserDir } from "./async-admission.ts";
import type { IngestAcceptanceMode } from "./buffered-protocol.ts";
import { logKeys } from "./ledger-log.ts";
import { orderedControl, type OrderedControl, type OrderedControlResult } from "./control-protocol.ts";
import {
  LedgerUnavailableError,
  type ClaimInput,
  type ClaimResult,
  type CommitInput,
  type CommitResult,
  type Ledger,
  type LedgerRecord,
  type LedgerTenant,
  type OrderedControlInput,
  type RevisionConflict,
  type SelectionInput,
} from "./ledger.ts";
import { MAX_DELIVERY_CONFLICTS } from "./vendor/delivery/delivery-contracts.ts";
import { assertTenantSegment, backoffMs, liveMachineId } from "./writer.ts";
import type { TenantLimiter } from "./tenant-limiter.ts";
import { ledgerHomeKey, ledgerHomeVerdict, validLedgerHome } from "./ledger-store.ts";

// ---- INGEST_LEDGER ----

export const INGEST_LEDGER_VAR = "INGEST_LEDGER";
export type IngestLedgerMode = "sql" | "s3";

/** Unset, "" or "sql": sql (today's ledger, byte for byte). Exactly "s3" otherwise; anything else throws. */
export function ingestLedgerMode(raw: string | undefined): IngestLedgerMode {
  if (raw === undefined || raw === "" || raw === "sql") return "sql";
  if (raw === "s3") return "s3";
  throw new Error(`session ingest: ${INGEST_LEDGER_VAR} must be sql or s3`);
}

// ---- keys ----

const sha256Hex = (v: string) => createHash("sha256").update(v).digest("hex");
const h = (v: string) => sha256Hex(v).slice(0, 32);
/**
 * The session key: the fence's epoch key, the ownership stub's and re-arm marker's file name, and an index
 * entry's session. JSON-encoded, so no (source, sessionId) pair can collide with another (a separator byte could).
 */
export const sessionKeyHash = (source: string, sessionId: string) => h(JSON.stringify([source, sessionId]));

/**
 * The revision index is sharded per origin by sha256(recordId)'s first 12 bits: 4096 shards, named by three hex
 * digits. A shard holds every record of the origin that hashes to it, so its size grows with the origin's whole
 * history: at 64 shards a 210k-record origin had ~660 KB shards, and every 100-record batch read and rewrote ~51
 * of them (~100 MB per admission). At 4096 the same origin has ~10 KB shards and a batch touches about one shard
 * per record. Shards of the 64-shard layout (two hex digits, LEGACY_REVISION_SHARDS) are never read; the one-time
 * `scripts/ledger-reshard-revisions.ts` merges them into this layout. Until it has run AND verified for an org, that
 * org's earlier entries are absent here, so a re-sent record at a stored revision with a new digest would be judged
 * new and land a second record at one revision (the reader then fails the session: relayhistory_revision_conflict).
 * So admission refuses (retries) for an org until its fence-authority marker records `revisionLayout: "4096"`,
 * which the operator writes only after the reshard's --verify pass succeeds for that org (or, for an org that never
 * wrote the 64-shard layout, after verifying none exists).
 */
export const REVISION_SHARDS = 4096;
/** The first three hex digits (12 bits) of sha256(recordId): `r=<3 hex>.json`, 4096 shards. */
export const revisionShard = (recordId: string) => createHash("sha256").update(recordId).digest("hex").slice(0, 3);
const SHARD = /^[0-9a-f]{3}$/;
/** The superseded 64-shard layout (`r=<2 hex>.json`, sha256(recordId)[0] % 64): read only by the reshard. */
export const LEGACY_REVISION_SHARDS = 64;
export const LEGACY_SHARD_KEY = /\/ledger\/revisions\/o=([0-9a-f]{32})\/r=([0-9a-f]{2})\.json$/;

export function s3LedgerKeys(keyRoot: string, tenant: LedgerTenant) {
  const dir = admissionUserDir(keyRoot, tenant);
  return {
    dir,
    fence: `${dir}/upload-fences.json`,
    batch: (originId: string, batchId: string) => `${dir}/ledger/batches/o=${h(originId)}/b=${h(batchId)}.json`,
    revisionsRoot: `${dir}/ledger/revisions`,
    /** The shard object holding `recordId`'s entry for this origin. */
    revisions: (originId: string, recordId: string) => `${dir}/ledger/revisions/o=${h(originId)}/r=${revisionShard(recordId)}.json`,
    revisionShard: (originId: string, shard: string) => `${dir}/ledger/revisions/o=${h(originId)}/r=${shard}.json`,
    ownersRoot: `${dir}/ledger/owners`,
    owner: (originId: string, source: string, sessionId: string) => ownerKeyIn(dir, originId, source, sessionId),
    rearm: (originId: string, source: string, sessionId: string) => `${dir}/ledger/rearm/o=${h(originId)}/${sessionKeyHash(source, sessionId)}.json`,
  };
}

/** An origin's ownership-stub directory under a user's admission directory `dir` (no trailing slash). */
export const ownersOriginPrefix = (dir: string, originId: string) => `${dir}/ledger/owners/o=${h(originId)}`;
/** A session's ownership stub under a user's admission directory `dir`. */
export const ownerKeyIn = (dir: string, originId: string, source: string, sessionId: string) => `${ownersOriginPrefix(dir, originId)}/s=${sessionKeyHash(source, sessionId)}.json`;

/** The deployment-wide fence-authority marker (FenceAuthorityDoc): covers every org. For after the FULL backfill. */
export const fenceAuthorityKey = (keyRoot: string) => `${keyRoot}/.ledger/fence-authority.json`;
/**
 * One org's fence-authority marker (OrgFenceAuthorityDoc): covers that org only. `orgId` is a validated tenant
 * segment (the claim's keysFor refuses anything else), so it is a plain path segment here.
 */
export const orgFenceAuthorityKey = (keyRoot: string, orgId: string) => `${keyRoot}/.ledger/fence-authority/${orgId}.json`;
/**
 * The deployment-wide STOP (FenceAuthorityStopDoc): while present, every claim of every org is refused, whatever
 * the per-org and deployment-wide markers say. The one-step kill switch. Its name starts with a dot, which no
 * tenant segment may (assertTenantSegment), so it can never be an org's marker. Covered by the consumer's read
 * grant on `fence-authority/*`.
 */
export const fenceAuthorityStopKey = (keyRoot: string) => `${keyRoot}/.ledger/fence-authority/.stop.json`;
/** The stop marker: `{"v":1,"stop":"all","writtenAtMs":<ms>}`. A present but invalid one refuses too (fail closed). */
export interface FenceAuthorityStopDoc { v: 1; stop: "all"; writtenAtMs: number }

// ---- object shapes ----

type Decision = "apply" | { outcome: "replay" | "stale"; result: number };
/** An ordered control's dedupe mark. A reset's mark names its request id: only a finish that ran it may close it. */
/**
 * `holders`: one random id per request that recorded the control pending (beginOrdered). An abort releases only its
 * own hold, and the entry goes only when no hold is left or SQL's verdict lands, so a refused duplicate never
 * releases a control another request got applied. Capped: a request that finds it full holds nothing (fail closed).
 */
export type PendingControl = ({ kind: "selection"; originId: string; sessions: [string, string][] } | { kind: "reset"; requestId: string }) & { holders?: string[] };
const MAX_HOLDERS = 32;
interface OrderedMark { epoch: string; version: string; digest: string; kind: "selection" | "reset"; result: number | null; requestId?: string }
export interface FenceDoc {
  /**
   * 1, or 2 while any control is `pending`. Readers from before `pending` existed accept only v1, so they refuse
   * (a retry) rather than ignore a pending disable or reset: every fence reader must run code that knows `pending`
   * before INGEST_S3_FENCE_MIRROR is turned on, and an older one fails closed meanwhile. editFence sets it.
   */
  v: 1 | 2;
  /** Random per created fence (newFence): a commit compares it with its claim's, so a deleted and recreated fence is never "unchanged". */
  instance: string;
  /** Bumped by every edit: a commit whose claim saw this (instance, version) has nothing to recheck. */
  version: number;
  /** Resets BEGUN (a reset's first CAS bumps it). New entries and owner stubs are stamped with it. */
  resets: number;
  /**
   * The reset count whose tombstones have all landed (<= resets). Entries are forgotten by THIS count, so a
   * begun-but-unfinished reset leaves every entry judged as before; the next reset retry or claim finishes it.
   */
  resetsCompleted: number;
  /** ms since epoch of the latest reset; only ever increases (applyFenceChange). 0: never reset. */
  lastResetAtMs: number;
  deleted: Record<string, [string, string][]>;
  /** Per origin, per sessionKey: bumped by every new deletion (a disable, or a reset tombstoning it), as ingest_fence_versions. */
  epochs: Record<string, Record<string, number>>;
  /** A reset's request id: null while it runs, then the count it tombstoned (a replay answers it). */
  resetRequests: Record<string, number | null>;
  ordered?: OrderedMark;
  /**
   * The Worker's fence mirror (s3ControlMirror) with SQL as the ORDERING authority: an ordered disable or reset is
   * PENDING here from before SQL decides until its verdict lands (key `epoch:version:digest`). Admission treats a
   * pending disable's sessions as deleted and refuses every claim while a reset is pending (fail closed); a control
   * SQL refuses is removed with no other effect.
   */
  pending?: Record<string, PendingControl>;
  /** The last ordered control (epoch, version) applied per session, and the last ordered reset: finalisation order. */
  controlOrder?: { reset?: [string, string]; sessions?: Record<string, Record<string, [string, string]>> };
}
/** A fence read: ABSENT (no object) is distinct from a present fence with nothing in it. */
export type FenceRead = { state: "absent" } | { state: "present"; fence: FenceDoc; version: ObjectVersion };

export interface BatchDoc {
  /** Present only for opt-in discovery attempts, persisted before revision merges. */
  discovery?: DiscoveryIntent;
  /** Exact writer membership, committed atomically with the matching intent. */
  discoveryMembership?: DiscoveryMembership;
  /** Original stale ordinals, before this attempt can merge its own revisions. */
  discoveryStale?: number[];
  /** Store identity selected before the first canonical write. */
  discoveryCanonical?: DiscoveryCanonical;
  /** Original batch size bounds server writer positions at commit. */
  discoveryRecordCount?: number;
  /** Intended live, non-stale positions selected by the original claim. */
  discoveryWriteOrdinals?: number[];
  v: 1;
  originId: string;
  batchId: string;
  digest: string;
  receiptId: string;
  state: "pending" | "committed";
  claimToken: string | null;
  fenceVersion: number;
  /** The claim's fence instance; null when the fence was absent. */
  fenceInstance: string | null;
  resets: number;
  /** The claim's fence snapshot: the epoch of every session of the batch, by sessionKey. */
  epochs: Record<string, number>;
}
/**
 * One stored revision: [revision, revisionId, digest, sessionKey | null, epoch, resets]. The last three are the
 * session it was written under and that session's generation (its fence epoch and the user's reset count, of
 * the claim that wrote it). An entry is FORGOTTEN (entryForgotten: a claim treats it as absent, a merge drops
 * it) once its generation is below the fence's for that session: a disable bumps the epoch, a reset bumps the
 * count, so a control costs one fence CAS however many records it forgets. Records with no session
 * (sessionKey null) are never forgotten by a control, as SQL keeps session-less revision rows.
 *
 * `revisionId` and `digest` may be null: a REVISION-ONLY entry. SQL has stored revisions without them
 * (`ingest_seed_proven_records`, the operator bootstrap from proven canonical objects, writes no revision id or
 * digest; buffered mode with the lazy policy judges by `ingest_lazy_native_slots`, which has a digest but no
 * revision id), and its stale check compares the stored revision only, "whatever its digest" (claim step c,
 * 20261105050010). So does this one: a claim judges every entry by `revision` alone. The backfill (#579) copies
 * those rows in this form; the ingest itself always writes full entries.
 */
export type IndexEntry = [number, string | null, string | null, string | null, number, number];
export interface IndexDoc { v: 1; originId: string; shard: string; records: Record<string, IndexEntry> }
/**
 * A re-arm marker: "this session's canonical objects may hold data written after its erasure; erase it again".
 * `machineId` is the writer's machine (writer.ts liveMachineId of the user's workspace and origin), which with the
 * marker's own admission directory (org, workspace) names exactly the canonical prefix the commit wrote.
 * `workspaceId`: the tenant's RAW workspace id (the path's `ws=` is its lossy layoutComponent), written by every commit
 * since the sweeper derives unstamped machines; absent on older markers. Never trusted alone: the sweeper uses it only
 * when it reproduces the marker's admission directory and machine (rearm-sweeper.ts derivedMachine).
 */
export interface RearmDoc { v: 1; originId: string; source: string; sessionId: string; machineId: string; atMs: number; workspaceId?: string }
/**
 * The ownership stub (ingest_session_ownership): the OLDEST generation this session was claimed under at its current epoch.
 * `machineId`: the claiming user's writer machine (writer.ts liveMachineId of the tenant's workspace and this origin),
 * computed by the ledger from the tenant, never from input. The re-arm sweeper erases only a marker whose machineId
 * equals it. Absent on stubs written before it existed (the next claim of the session fills it in) and on backfilled ones.
 */
export interface OwnerDoc { v: 1; originId: string; source: string; sessionId: string; epoch: number; resets: number; machineId?: string }

/**
 * The fence-authority marker. Two forms; a claim for tenant org X admits only if one of them is valid:
 *   `<keyRoot>/.ledger/fence-authority/<X>.json`  PER ORG (OrgFenceAuthorityDoc: these fields plus `orgId`, which
 *       must equal X). Used first: an org is turned on once ITS users' state has been backfilled. A per-org marker
 *       that is present but invalid, or names another org, refuses (fail closed); the deployment-wide one is then
 *       not consulted.
 *   `<keyRoot>/.ledger/fence-authority.json`       DEPLOYMENT-WIDE (exactly these fields): every org at once, for
 *       after the FULL backfill of every org.
 * An operator writes a marker, once, and ONLY when all of these hold (for its org, or for every org):
 *   fenceBackfill "complete"  the one-time fence backfill (0005 "The buffered backlog" step 0) has copied every
 *                             user's SQL deletions and resets (upload_deletions, upload_resets) into their fence;
 *   revisionBackfill "complete"  SQL ingest_record_revisions is copied into the index shards at the current generation
 *                             (s3LedgerObjects mergeIndex, recordGeneration), so a pre-cutover revision is still stale;
 *   ownershipBackfill "complete" SQL ingest_session_ownership (and every session with SQL revisions) is copied into
 *                             owner stubs (registerOwner), so an S3 reset owns sessions only SQL knew. Both copies run
 *                             AFTER every writer of SQL ownership has stopped (INGEST_LEDGER=s3 everywhere it admits):
 *                             the S3 reset reads only owner stubs;
 *   controlMirror "on"        every control route writes the S3 fence before SQL (INGEST_S3_FENCE_MIRROR=on on
 *                             the Worker, or this ledger's own controls on self-host), so no deletion lands in
 *                             SQL alone from then on;
 *   rearmSweeper "live"       the re-arm sweeper (rearm-sweeper.ts) runs against this bucket and key root, armed and
 *                             not in dry run, so every `ledger/rearm/` marker is erased again;
 *   revisionLayout "4096"     the revision index is in the 4096-shard layout for every user it covers: any 64-shard
 *                             shards were merged by scripts/ledger-reshard-revisions.ts and its --verify pass read
 *                             every legacy entry back from the new layout at an equal or higher revision (or the
 *                             listing showed no legacy shard). A marker without it refuses: the new layout alone
 *                             cannot tell a never-indexed record from one indexed only in the 64-shard layout;
 *   workerHttpAdmission "off" the Worker's HTTP upload path (its ledger is SQL: INGEST_LEDGER=s3 refuses there) no
 *                             longer admits for any user this deployment's S3 consumers serve: stopped, or redirected
 *                             to direct upload (hosted: INGEST_HTTP_ADMISSION_STOPPED_ORGS, http-admission-stop.ts),
 *                             BEFORE the revision and ownership backfills run. An admission it made
 *                             after them would be absent from the S3 index and owner stubs, so a direct upload could
 *                             later re-admit an older or equal revision (#250) and the session would escape S3 resets.
 *                             0005's "compare against the HTTP path" step therefore runs BEFORE the marker is written.
 * Without it an absent fence cannot be told from a user whose SQL deletions were never copied, so admission
 * refuses (retries) rather than treat absent as empty. Deleting it is the kill switch for NEW claims only: each
 * ledger trusts a valid read for up to 60 s (fenceAuthorityTtlMs), and a batch already claimed still commits
 * (commit never reads the marker), so its canonical objects can land after the marker is gone. The cache is per
 * org, and errors carry codes only (never an org id).
 */
export interface FenceAuthorityDoc { v: 1; fenceBackfill: "complete"; revisionBackfill: "complete"; ownershipBackfill: "complete"; controlMirror: "on"; rearmSweeper: "live"; revisionLayout: "4096"; workerHttpAdmission: "off"; writtenAtMs: number }
/** The per-org marker: FenceAuthorityDoc plus the org it covers (it must match the key it is stored under). */
export interface OrgFenceAuthorityDoc extends FenceAuthorityDoc { orgId: string }

const isObject = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);
const count = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
const str = (v: unknown): v is string => typeof v === "string" && v.length > 0;
const HEX64 = /^[0-9a-f]{64}$/;
const HEX32 = /^[0-9a-f]{32}$/;
const TOKEN = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const pairOk = (p: unknown): p is [string, string] => Array.isArray(p) && p.length === 2 && str(p[0]) && str(p[1]);
/** A client-supplied id used as a fence map key (origin, reset request): never the prototype setter's name. */
const mapKey = (v: unknown): v is string => str(v) && v !== "__proto__";
/** Own properties only: an origin named `constructor` or `toString` must never read Object.prototype. */
const own = <T>(o: Record<string, T>, k: string): T | undefined => (Object.hasOwn(o, k) ? o[k] : undefined);
const exactKeys = (o: Record<string, unknown>, keys: string[]) => Object.keys(o).length === keys.length && keys.every((k) => Object.hasOwn(o, k));

export function validFence(v: unknown): v is FenceDoc {
  if (!isObject(v) || (v.v !== 1 && v.v !== 2) || typeof v.instance !== "string" || !TOKEN.test(v.instance) || !count(v.version) || !count(v.resets) || !count(v.lastResetAtMs)
    || !isObject(v.deleted) || !isObject(v.epochs) || !isObject(v.resetRequests)) return false;
  // A fence from before `resetsCompleted`: it means `resets` when no reset is running, else fail closed (we
  // cannot know which tombstones landed). readFence fills it in; nothing else may treat it as absent.
  if (v.resetsCompleted === undefined) { if (Object.values(v.resetRequests).includes(null)) return false; }
  else if (!count(v.resetsCompleted) || v.resetsCompleted > v.resets) return false;
  if (Object.hasOwn(v.deleted, "__proto__") || Object.hasOwn(v.epochs, "__proto__") || Object.hasOwn(v.resetRequests, "__proto__")) return false;
  if (!Object.values(v.deleted).every((list) => Array.isArray(list) && list.every(pairOk))) return false;
  if (!Object.values(v.epochs).every((m) => isObject(m) && Object.entries(m).every(([k, n]) => HEX32.test(k) && count(n)))) return false;
  if (!Object.values(v.resetRequests).every((n) => n === null || count(n))) return false;
  const ctl = (t: unknown) => Array.isArray(t) && t.length === 2 && str(t[0]) && typeof t[1] === "string" && /^[1-9][0-9]{0,18}$/.test(t[1]);
  if (v.pending !== undefined && !(isObject(v.pending) && !Object.hasOwn(v.pending, "__proto__") && Object.values(v.pending).every((p) => isObject(p)
    && ((p.kind === "selection" && mapKey(p.originId) && Array.isArray(p.sessions) && p.sessions.every(pairOk)) || (p.kind === "reset" && mapKey(p.requestId)))
    && (p.holders === undefined || (Array.isArray(p.holders) && p.holders.length <= MAX_HOLDERS && p.holders.every((t) => typeof t === "string" && TOKEN.test(t))))))) return false;
  const co = v.controlOrder;
  if (co !== undefined && !(isObject(co) && (co.reset === undefined || ctl(co.reset)) && (co.sessions === undefined || (isObject(co.sessions)
    && !Object.hasOwn(co.sessions, "__proto__") && Object.values(co.sessions).every((m) => isObject(m) && Object.entries(m).every(([k, t]) => HEX32.test(k) && ctl(t))))))) return false;
  const o = v.ordered;
  return o === undefined || (isObject(o) && str(o.epoch) && typeof o.version === "string" && /^[1-9][0-9]{0,18}$/.test(o.version) && str(o.digest)
    && (o.kind === "selection" || o.kind === "reset") && (o.result === null || count(o.result)) && (o.requestId === undefined || mapKey(o.requestId)));
}
const matchingEpochs = (candidate: Record<string, number>, snapshot: Record<string, unknown>) =>
  Object.entries(candidate).every(([k, n]) => Object.hasOwn(snapshot, k) && snapshot[k] === n);
const coversOrdinals = (available: readonly number[], required: readonly number[]) => {
  const positions = new Set(available);
  return required.every((i) => positions.has(i));
};
const validWriteOrdinals = (v: unknown, stale: unknown, total: unknown): v is number[] =>
  validDiscoveryOrdinals(v) && v.length > 0 && validDiscoveryOrdinals(stale)
  && typeof total === "number" && count(total) && v.every((i) => i < total && !stale.includes(i));
const sameCanonical = (a: DiscoveryCanonical | undefined, b: DiscoveryCanonical | undefined) =>
  a !== undefined && b !== undefined && a.provider === b.provider && a.bucket === b.bucket && a.keyRoot === b.keyRoot;
export function validBatch(v: unknown): v is BatchDoc {
  return isObject(v) && v.v === 1 && str(v.originId) && str(v.batchId) && typeof v.digest === "string" && HEX64.test(v.digest)
    && typeof v.receiptId === "string" && /^rhr_[0-9a-f]{64}$/.test(v.receiptId) && (v.state === "pending" || v.state === "committed")
    && (v.claimToken === null || (typeof v.claimToken === "string" && TOKEN.test(v.claimToken))) && count(v.fenceVersion)
    && (v.fenceInstance === null || (typeof v.fenceInstance === "string" && TOKEN.test(v.fenceInstance))) && count(v.resets)
    && isObject(v.epochs) && Object.entries(v.epochs).every(([k, n]) => HEX32.test(k) && count(n))
    && (v.discoveryStale === undefined || validDiscoveryOrdinals(v.discoveryStale))
    && (v.discoveryRecordCount === undefined || (v.discoveryStale !== undefined && count(v.discoveryRecordCount)))
    && (v.discoveryWriteOrdinals === undefined || validWriteOrdinals(v.discoveryWriteOrdinals, v.discoveryStale, v.discoveryRecordCount))
    && (v.discoveryCanonical === undefined || (v.discoveryStale !== undefined && validCanonical(v.discoveryCanonical)))
    && (v.discovery === undefined || (Array.isArray(v.discoveryStale) && validDiscoveryIntent(v.discovery)
      && v.discovery.candidate.originId === v.originId && v.discovery.candidate.batchId === v.batchId
      && v.discovery.candidate.batchDigest === v.digest && v.discovery.candidate.claimToken === v.claimToken
      && v.discovery.candidate.fenceInstance === v.fenceInstance && v.discovery.candidate.fenceVersion === v.fenceVersion
      && v.discovery.candidate.resets === v.resets
      && matchingEpochs(v.discovery.candidate.epochs, v.epochs)
      && (v.discoveryCanonical === undefined || sameCanonical(v.discovery.candidate.canonical, v.discoveryCanonical))
      && JSON.stringify(v.discovery.candidate.excludedRecordOrdinals) === JSON.stringify(v.discoveryStale)))
    && (v.discoveryMembership === undefined || (validDiscoveryMembership(v.discoveryMembership, v.discovery as DiscoveryIntent | undefined,
      v.discoveryStale as number[] | undefined, v.discoveryRecordCount as number | undefined)
      && (v.discoveryWriteOrdinals === undefined || coversOrdinals(v.discoveryWriteOrdinals as number[], v.discoveryMembership.writtenRecordOrdinals))));
}
const entryOk = (r: unknown): r is IndexEntry => Array.isArray(r) && r.length === 6 && Number.isSafeInteger(r[0]) && (r[0] as number) >= 1 && (r[1] === null || str(r[1]))
  && (r[2] === null || (typeof r[2] === "string" && HEX64.test(r[2]))) && (r[3] === null || (typeof r[3] === "string" && HEX32.test(r[3]))) && count(r[4]) && count(r[5]);
/** A shard of the superseded 64-shard layout (two hex digits), as the reshard reads it. */
export function validLegacyIndex(v: unknown): v is IndexDoc {
  return isObject(v) && v.v === 1 && str(v.originId) && typeof v.shard === "string" && /^[0-9a-f]{2}$/.test(v.shard) && isObject(v.records)
    && Object.values(v.records).every(entryOk);
}
export function validIndex(v: unknown): v is IndexDoc {
  return isObject(v) && v.v === 1 && str(v.originId) && typeof v.shard === "string" && SHARD.test(v.shard) && isObject(v.records)
    && Object.values(v.records).every(entryOk); // record ids are read with own() and Maps only, so any id is a plain key
}
export function validOwner(v: unknown): v is OwnerDoc {
  return isObject(v) && v.v === 1 && str(v.originId) && str(v.source) && str(v.sessionId) && count(v.epoch) && count(v.resets)
    && (v.machineId === undefined || (typeof v.machineId === "string" && /^srv_[0-9a-f]{32}$/.test(v.machineId)));
}
export function validRearm(v: unknown): v is RearmDoc {
  const base = ["v", "originId", "source", "sessionId", "machineId", "atMs"];
  return isObject(v) && (exactKeys(v, base) || (exactKeys(v, [...base, "workspaceId"]) && typeof v.workspaceId === "string")) && v.v === 1 && mapKey(v.originId)
    && str(v.source) && str(v.sessionId) && typeof v.machineId === "string" && /^srv_[0-9a-f]{32}$/.test(v.machineId) && count(v.atMs);
}
/** True when `key` is where ledger-s3 writes `doc`'s marker (its origin hash and session key), under `dir`. */
export function rearmKeyMatches(dir: string, key: string, doc: RearmDoc): boolean {
  return key === `${dir}/ledger/rearm/o=${h(doc.originId)}/${sessionKeyHash(doc.source, doc.sessionId)}.json`;
}
const AUTHORITY_FIELDS = ["v", "fenceBackfill", "revisionBackfill", "ownershipBackfill", "controlMirror", "rearmSweeper", "revisionLayout", "workerHttpAdmission", "writtenAtMs"];
/** The per-org marker's shape (its `orgId` is checked against the key by the claim: ledger_fence_authority_org_mismatch). */
export function validOrgFenceAuthority(v: unknown): v is OrgFenceAuthorityDoc {
  if (!isObject(v) || !str(v.orgId)) return false;
  const { orgId: _orgId, ...rest } = v;
  return Object.keys(v).length === AUTHORITY_FIELDS.length + 1 && validFenceAuthority(rest);
}
export function validFenceAuthorityStop(v: unknown): v is FenceAuthorityStopDoc {
  return isObject(v) && exactKeys(v, ["v", "stop", "writtenAtMs"]) && v.v === 1 && v.stop === "all" && count(v.writtenAtMs) && v.writtenAtMs > 0;
}
export function validFenceAuthority(v: unknown): v is FenceAuthorityDoc {
  return isObject(v) && exactKeys(v, AUTHORITY_FIELDS) && v.v === 1
    && v.fenceBackfill === "complete" && v.revisionBackfill === "complete" && v.ownershipBackfill === "complete" && v.controlMirror === "on" && v.rearmSweeper === "live"
    && v.revisionLayout === "4096" && v.workerHttpAdmission === "off" && count(v.writtenAtMs) && v.writtenAtMs > 0;
}

// ---- fence rules (shared with the backfill and the drain: never reimplement them) ----

/**
 * A valid fence with every field present: a fence written before `resetsCompleted` existed (validFence accepts it
 * only with no reset running) gets `resetsCompleted = resets`. readFence applies it; call it on any other read.
 */
export function normalizedFence(f: FenceDoc): FenceDoc {
  return (f as Partial<FenceDoc>).resetsCompleted === undefined ? { ...f, resetsCompleted: f.resets } : f;
}

/** The ONLY way a fence is created: empty, version 0, a fresh random instance id. */
export function newFence(newId: () => string = randomUUID): FenceDoc {
  const instance = newId();
  if (!TOKEN.test(instance)) throw new LedgerUnavailableError("ledger_fence_instance_invalid");
  return { v: 1, instance, version: 0, resets: 0, resetsCompleted: 0, lastResetAtMs: 0, deleted: {}, epochs: {}, resetRequests: {} };
}

/** What a missing fence means to ADMISSION (claim / commit) only: nothing deleted, never reset. Never written. */
const ABSENT_VIEW: FenceDoc = Object.freeze({ v: 1, instance: "", version: 0, resets: 0, resetsCompleted: 0, lastResetAtMs: 0, deleted: {}, epochs: {}, resetRequests: {} }) as FenceDoc;
const admissionView = (read: FenceRead): FenceDoc => (read.state === "present" ? read.fence : ABSENT_VIEW);
/** The fence an admission judges by: the stored one, or the empty view of an absent fence (exported for the reshard). */
export const admissionFenceView = admissionView;
const instanceOf = (read: FenceRead): string | null => (read.state === "present" ? read.fence.instance : null);

/** A session's current epoch in the fence (0 when it never had one). */
export function fenceEpoch(fence: FenceDoc, originId: string, sessionKey: string): number {
  const m = own(fence.epochs, originId);
  return (m && own(m, sessionKey)) ?? 0;
}
export function isDeleted(fence: FenceDoc, originId: string, source: string, sessionId: string): boolean {
  return (own(fence.deleted, originId) ?? []).some(([s, id]) => s === source && id === sessionId);
}
/** Every session admission must treat as deleted for an origin: the tombstones plus every pending ordered disable's. */
export function admissionDeletedPairs(fence: FenceDoc, originId: string): [string, string][] {
  const out = [...(own(fence.deleted, originId) ?? [])];
  for (const p of Object.values(fence.pending ?? {})) if (p.kind === "selection" && p.originId === originId) out.push(...p.sessions);
  return out;
}
/** As admission sees it (the drain too): deleted, or named by a pending ordered disable. */
export function isDeletedForAdmission(fence: FenceDoc, originId: string, source: string, sessionId: string): boolean {
  return admissionDeletedPairs(fence, originId).some(([s, id]) => s === source && id === sessionId);
}
/** A pending ordered reset: admission refuses every claim (a retry) until SQL's verdict lands in the fence. */
export const hasPendingReset = (fence: FenceDoc) => Object.values(fence.pending ?? {}).some((p) => p.kind === "reset");

export interface FenceChange {
  /** Tombstone these sessions. A NEW deletion bumps the session's epoch; an existing one changes nothing. */
  deletions?: { originId: string; sessions: [string, string][] }[];
  /**
   * Record a reset. A NEW request id is recorded (`result`: null while it runs, or its final count), increments
   * `resets` and raises `lastResetAtMs` to `atMs` (never lowers it). A known request id changes nothing. With a
   * final count (an already finished reset, e.g. the backfill copying SQL's) and no other reset still running,
   * `resetsCompleted` follows `resets`: the caller applies that reset's tombstones in the same edit.
   */
  reset?: { requestId: string; atMs: number; result: number | null };
}
export interface FenceChangeResult { changed: boolean; newlyDeleted: [string, string, string][]; reset: "recorded" | "known" | null }

/**
 * ledger-s3's exact fence rules, applied in place to `fence` (a copy you own; editFence passes one). The backfill
 * and the control routes call this; nothing else edits `deleted`, `epochs`, `resets`, `lastResetAtMs` or
 * `resetRequests`. Bad input throws `ledger_input_refused`.
 */
export function applyFenceChange(fence: FenceDoc, change: FenceChange): FenceChangeResult {
  const newlyDeleted: [string, string, string][] = [];
  let reset: FenceChangeResult["reset"] = null;
  for (const d of change.deletions ?? []) {
    if (!mapKey(d.originId) || !Array.isArray(d.sessions) || !d.sessions.every(pairOk)) throw new LedgerUnavailableError("ledger_input_refused");
    const have = new Map((own(fence.deleted, d.originId) ?? []).map((p) => [pairId(p[0], p[1]), p]));
    let epochs = own(fence.epochs, d.originId);
    for (const [s, id] of d.sessions) {
      if (have.has(pairId(s, id))) continue;
      have.set(pairId(s, id), [s, id]);
      if (!epochs) epochs = fence.epochs[d.originId] = {};
      const k = sessionKeyHash(s, id);
      epochs[k] = (own(epochs, k) ?? 0) + 1;
      newlyDeleted.push([d.originId, s, id]);
    }
    if (have.size) fence.deleted[d.originId] = [...have.values()].sort(pairCompare);
  }
  if (change.reset) {
    const { requestId, atMs, result } = change.reset;
    if (!mapKey(requestId) || !count(atMs) || !(result === null || count(result))) throw new LedgerUnavailableError("ledger_input_refused");
    if (Object.hasOwn(fence.resetRequests, requestId)) reset = "known";
    else {
      fence.resetRequests[requestId] = result;
      fence.resets += 1;
      fence.lastResetAtMs = Math.max(fence.lastResetAtMs, atMs);
      if (result !== null && !Object.values(fence.resetRequests).includes(null)) fence.resetsCompleted = fence.resets;
      reset = "recorded";
    }
  }
  return { changed: newlyDeleted.length > 0 || reset === "recorded", newlyDeleted, reset };
}

/** The generation a record (or owner stub) written now for (source, sessionId) is stamped with: [sessionKey, epoch, resets BEGUN]. */
export function recordGeneration(fence: FenceDoc, originId: string, source: string, sessionId: string | null): [string | null, number, number] {
  if (sessionId === null) return [null, 0, 0];
  const k = sessionKeyHash(source, sessionId);
  return [k, fenceEpoch(fence, originId, k), fence.resets];
}

/**
 * True when the fence has forgotten this entry: it was written before a reset that has COMPLETED (its tombstones
 * landed), or under an older epoch of its session (a disable, or a reset's tombstone, since). A reset that is begun
 * but unfinished forgets nothing. An entry newer than this fence knows was written after it was read, so it
 * counts. Session-less entries are never forgotten.
 */
export function entryForgotten(fence: FenceDoc, originId: string, e: IndexEntry): boolean {
  const [, , , k, epoch, resets] = e;
  if (k === null) return false;
  return resets < fence.resetsCompleted || epoch < fenceEpoch(fence, originId, k);
}
const genNewer = (a: { epoch: number; resets: number }, b: { epoch: number; resets: number }) => a.resets > b.resets || (a.resets === b.resets && a.epoch > b.epoch);

// ---- store IO ----

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false });

/** A store failure as a ledger code: never the message (it can quote a key). */
function storeFailure(error: unknown): LedgerUnavailableError {
  if (error instanceof LedgerUnavailableError) return error;
  if (isObjectStoreError(error)) {
    const failure = new LedgerUnavailableError(`ledger_store_${error.code}`);
    const status = error.status;
    if (typeof status === "number" && Number.isSafeInteger(status) && status >= 100 && status <= 599) failure.storeStatus = status;
    else if (error.transportCause) failure.storeCause = error.transportCause;
    return failure;
  }
  return new LedgerUnavailableError("ledger_store_error");
}

async function readDoc<T>(store: ObjectStore, key: string, valid: (v: unknown) => v is T, invalidCode: string): Promise<{ doc: T; version: ObjectVersion } | null> {
  let raw: Uint8Array, version: ObjectVersion;
  try {
    const got = await store.getObject(objectKey(key));
    version = got.meta.version;
    raw = await readAll(got.body);
  } catch (error) {
    if (isObjectStoreError(error, "not_found")) return null;
    throw storeFailure(error);
  }
  let value: unknown;
  try { value = JSON.parse(decoder.decode(raw)); } catch { throw new LedgerUnavailableError(invalidCode); }
  // Fail closed: an unreadable ledger object is a retry, never an empty one.
  if (!valid(value)) throw new LedgerUnavailableError(invalidCode);
  return { doc: value, version };
}

/** Create-only (no version) or compare-and-swap. false: lost the race (re-read and retry). */
async function casPut(store: ObjectStore, key: string, doc: unknown, version: ObjectVersion | undefined): Promise<boolean> {
  try {
    await store.put(objectKey(key), encoder.encode(JSON.stringify(doc)), version ? { ifMatch: version, contentType: "application/json" } : { ifNoneMatch: true, contentType: "application/json" });
    return true;
  } catch (error) {
    if (isObjectStoreError(error, "precondition_failed") || isObjectStoreError(error, "already_exists")) return false;
    throw storeFailure(error);
  }
}

/** UTF-8 byte order: Postgres `COLLATE "C"`, as the SQL ledger sorts. */
const byteCompare = (a: string, b: string) => Buffer.compare(Buffer.from(a, "utf8"), Buffer.from(b, "utf8"));
const pairCompare = (a: [string, string], b: [string, string]) => byteCompare(a[0], b[0]) || byteCompare(a[1], b[1]);
const pairId = (source: string, sessionId: string) => JSON.stringify([source, sessionId]);

/** Bounded parallel map (one invocation's sockets). */
async function mapLimit<T, R>(items: readonly T[], limit: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out = new Array<R>(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) { const i = next++; out[i] = await fn(items[i]!); }
  }));
  return out;
}

function discoveryRecordGroups(records: LedgerRecord[], code = "ledger_discovery_input_refused") {
  const groups = discoveryRawGroups(records);
  if (!groups) throw new LedgerUnavailableError(code);
  return groups;
}

// ---- claim judging (module level: the log-mode admission reuses the exact legacy rules) ----

/** Every distinct (source, session) the batch names: its session list and its records' sessions (SQL's UNION). */
export function batchPairs(sessions: [string, string][], records: LedgerRecord[]): [string, string][] {
  const all = new Map<string, [string, string]>();
  for (const p of sessions) all.set(pairId(p[0], p[1]), [p[0], p[1]]);
  for (const r of records) if (r.sessionId !== null) all.set(pairId(r.source, r.sessionId), [r.source, r.sessionId]);
  return [...all.values()].sort(pairCompare);
}

/** The batch's records whose session the fence has not deleted: the only ones claim (c) judges, so the only shards it reads. */
export function liveRecords(input: Pick<ClaimInput, "originId" | "records">, fence: FenceDoc) {
  const fenced = new Set(admissionDeletedPairs(fence, input.originId).map(([s, id]) => pairId(s, id)));
  return input.records.filter((r) => r.sessionId === null || !fenced.has(pairId(r.source, r.sessionId)));
}
/** Claim steps (b) and (c): the deletion filter, then #250's revision rules over the origin's stored index. */
export function judge(input: Pick<ClaimInput, "originId" | "sessions" | "records">, keys: ReturnType<typeof s3LedgerKeys>, fence: FenceDoc, shards: Map<string, IndexDoc["records"]>) {
  const fenced = new Set(admissionDeletedPairs(fence, input.originId).map(([s, id]) => pairId(s, id)));
  const deleted = batchPairs(input.sessions, input.records).filter(([s, id]) => fenced.has(pairId(s, id)));
  const deletedSet = new Set(deleted.map(([s, id]) => pairId(s, id)));
  const live = input.records.map((r, ord) => ({ ...r, ord })).filter((r) => r.sessionId === null || !deletedSet.has(pairId(r.source, r.sessionId)));
  // Per (origin, record id), whichever session stored it; an entry the fence has forgotten counts as absent.
  const storedOf = (r: (typeof live)[number]) => {
    const e = own(shards.get(keys.revisions(input.originId, r.recordId))!, r.recordId);
    return e && !entryForgotten(fence, input.originId, e) ? e[0] : undefined;
  };
  // Identity order (record_id, revision, revision_id, ord); a NEW revision is judged against its first peer.
  const sorted = [...live].sort((a, b) => byteCompare(a.recordId, b.recordId) || a.revision - b.revision || byteCompare(a.revisionId, b.revisionId) || a.ord - b.ord);
  const peers = new Map<string, (typeof live)[number]>();
  for (const r of sorted) { const k = JSON.stringify([r.recordId, r.revision]); if (!peers.has(k)) peers.set(k, r); }
  const conflicts: RevisionConflict[] = [];
  const stale: number[] = [];
  let twins = 0;
  for (const r of sorted) {
    const stored = storedOf(r);
    if (stored !== undefined && stored >= r.revision) { stale.push(r.ord); continue; }
    const peer = peers.get(JSON.stringify([r.recordId, r.revision]))!;
    if (peer.revisionId !== r.revisionId && peer.digest !== r.digest) {
      twins++;
      if (conflicts.length < MAX_DELIVERY_CONFLICTS)
        conflicts.push({ recordId: r.recordId, submittedRevisionId: r.revisionId, submittedRevision: r.revision, submittedDigest: r.digest,
          currentRevisionId: peer.revisionId, currentRevision: r.revision, currentDigest: peer.digest });
    }
  }
  stale.sort((a, b) => a - b);
  return { deleted, deletedSet, stale, conflicts, twins, fast: stale.length === live.length };
}


// ---- the ledger ----

export interface S3LedgerOptions {
  /** Default absent. Producer hints only: no queue, environment switch or consumer authority. */
  committedDiscovery?: { canonical: DiscoveryCanonical };
  /** Only inline acceptance: "buffered" refuses at construction. */
  acceptanceMode?: IngestAcceptanceMode;
  /** CAS attempts per object before `ledger_*_contended` (default 8, as the manifest and the journal). */
  casAttempts?: number;
  /**
   * Ledger requests one claim or commit runs at once: revision-index shard reads and merges, ownership stubs and
   * re-arm markers (default 6, a Cloudflare Worker's concurrent-connection budget). Different shard objects never
   * order against each other (each merge is its own CAS), so this changes latency only. Self-host and the hosted
   * Lambda, which have no such budget, use SERVER_LEDGER_PARALLEL. 1..64.
   */
  parallel?: number;
  /**
   * "required": every claim first checks `<keyRoot>/.ledger/fence-authority.json` (FenceAuthorityDoc) and
   * answers a retry (`ledger_fence_authority_missing` / `_invalid`) without it. The hosted Lambda always sets
   * it; self-host always sets it with INGEST_LEDGER=s3 (every admission path). Controls are never gated.
   */
  fenceAuthority?: "required";
  /** How long a VALID marker read is trusted (default 60 s). A missing or invalid one is never cached. */
  fenceAuthorityTtlMs?: number;
  /**
   * The fork guard of a ledger relocation (ledger-store.ts LedgerHomeDoc, docs/ledger-relocation.md), checked with the
   * fence-authority marker and cached with it (needs `fenceAuthority: "required"`): the marker
   * `<keyRoot>/.ledger/fence-authority/.ledger-home.json` in THIS ledger's store naming another bucket than `expect` refuses every claim
   * (`ledger_home_moved`); absent, a claim refuses only when `required` (a separate ledger bucket is configured).
   * Unset: no check, no request.
   */
  ledgerHome?: { expect: string; required: boolean };
  /**
   * false: a claim never completes a reset another attempt left running; it admits against the fence as it is
   * (a running reset is a state claims already handle) and only the reset's own retry completes it. Self-host
   * sets false, because its SQL mirror runs on the control path only: a claim-side completion would land the
   * tombstones in S3 and never reach SQL. Default true (hosted: no SQL; the reset retry replays the count).
   */
  claimCompletesResets?: boolean;
  /**
   * true (INGEST_LEDGER_LOG_COMMIT=on): a legacy claim or commit on a stream that is in log mode (its log entry 0, the
   * durable mode marker of ledger-log.ts, exists) is refused as a retry (`ledger_stream_log_mode`), so a legacy writer
   * can never commit behind a stream's log. The marker HEAD runs in parallel with the claim's (and commit's) first
   * reads, so it adds a request but no serial round trip. Default false: no extra request, byte-identical to before.
   */
  logModeGuard?: boolean;
  /**
   * true: a reset only BEGINS (records the request id, resets + 1, lastResetAtMs: one fence CAS) and answers at
   * once; it never lists owner stubs. For a caller with a hard subrequest budget (the Worker's fence mirror,
   * INGEST_S3_FENCE_MIRROR): the next claim that completes resets, or a reset retry through a full ledger, finishes
   * it, and until then every entry is judged as before (resetsCompleted). Its answer counts nothing (0).
   */
  resetBeginOnly?: boolean;
  /**
   * INGEST_LEDGER_LOG_ERASE=on (self-host, with INGEST_LEDGER_LOG_COMMIT=on; ledger-log-erase.ts): run by every reset
   * once its begin CAS is decided (applied, a replay, or an ordered stale) and BEFORE the reset completes or answers,
   * with the fence's `resets` as that CAS saw it, to delete the user's unapplied log payloads that reset superseded.
   * A throw fails the reset (retryable; a begun reset stays in flight, so log admission keeps refusing the user) and
   * the reset's retry runs it again. Unset: nothing extra, byte-identical to before.
   */
  resetLogErase?: (tenant: LedgerTenant, resets: number) => Promise<unknown>;
  /**
   * The per-tenant upload limit (tenant-limiter.ts): `acquireSlot` / `releaseSlot` count this process's in-flight
   * admissions per org and per (org, user), with no store or database call. Self-host (selfhostS3Ledger) always
   * sets one per replica. Absent: no limit (the hosted Lambda: reserved concurrency and SQS batch size 1 bound it,
   * and its deliver deps take no slot).
   */
  tenantLimiter?: TenantLimiter;
  nowMs?: () => number;
  sleep?: (ms: number) => Promise<void>;
  random?: () => number;
  newToken?: () => string;
}

const PARALLEL = 6;
/**
 * `parallel` for a server process (self-host ingest-edge, the hosted upload-admission Lambda): a 100-record batch
 * falls in ~100 of the 4096 index shards, so at 6 its reads and merges take ~17 sequential waves each; at 32, ~4.
 * Shards are ~10 KB, so this many in flight costs little memory (scripts/bench/s3-ledger-admission.ts).
 */
export const SERVER_LEDGER_PARALLEL = 32;
export const LEDGER_PARALLEL_VAR = "INGEST_LEDGER_PARALLEL";
/**
 * A server's `parallel`: INGEST_LEDGER_PARALLEL when set (an integer 1..64, nothing else: a typo refuses startup
 * rather than silently running at the default), else SERVER_LEDGER_PARALLEL.
 */
export function serverLedgerParallel(env: Record<string, string | undefined>): number {
  const raw = env[LEDGER_PARALLEL_VAR];
  if (raw === undefined || raw === "") return SERVER_LEDGER_PARALLEL;
  if (!/^[1-9][0-9]?$/.test(raw) || Number(raw) > 64) throw new LedgerUnavailableError("ledger_parallel_invalid");
  return Number(raw);
}
/** Reset: ownership stubs read at once per LIST page. */
const RESET_READS = 8;

/**
 * One entry to merge. `revisionId` / `digest` null: a revision-only entry (IndexEntry), for the backfill of SQL
 * rows that have none (seeded proven records: both null; lazy native slots: revisionId null). Stamp the generation
 * with recordGeneration(fence, origin, source, sessionId); a row with no session takes [null, 0, 0].
 */
export interface IndexEntryInput { recordId: string; revision: number; revisionId: string | null; digest: string | null; sessionKey: string | null; epoch: number; resets: number }

/** Validates one IndexEntryInput (the backfill builds them from SQL rows): `ledger_input_refused` when malformed. */
export function checkIndexEntryInput(r: IndexEntryInput): void {
  if (!isObject(r) || !str(r.recordId) || !entryOk([r.revision, r.revisionId, r.digest, r.sessionKey, r.epoch, r.resets])) throw new LedgerUnavailableError("ledger_input_refused");
}

/**
 * The ledger's objects with their exact semantics, shared so other S3-native jobs (the backlog drain, the fence
 * backfill, the control routes' fence-first write) read and merge the SAME formats rather than their own:
 *
 *   keysFor(tenant)                     the per-user keys (refuses a non-segment org)
 *   readFence(key)                      FenceRead: {state: "absent"} or {state: "present", fence, version};
 *                                       unreadable throws (fail closed). The drain must refuse "absent".
 *   editFence(key, edit)                CAS edit; an absent fence starts from newFence(); `edit` returns
 *                                       {next: null} for no change; version + 1 per write. Change the fence
 *                                       only through applyFenceChange inside `edit`.
 *   readIndex(key)                      a revision index shard, or null when absent; unreadable throws
 *   mergeIndex(key, fence, origin, entries)  per record: a same-session newer generation wins, else the max
 *                                       revision; an equal revision keeps the stored entry; entries the fence
 *                                       has forgotten are dropped (both stored and incoming). CAS-retried.
 *   mergeIndexBatches(key, fence, origin, batches)  one read-CAS applying the batches in order, each chosen as one
 *                                       mergeIndex call chooses: what one mergeIndex per batch would leave, one write
 *   registerOwner(key, doc)           the ownership stub, kept at its oldest generation of its current epoch
 *   writeRearm(key, marker)             the re-arm marker for the eraser: created, or re-armed (If-Match) when present
 *   readBatch(key)                      a batch record, or null when absent
 */
export function s3LedgerObjects(store: ObjectStore, keyRoot: string, opts: Omit<S3LedgerOptions, "acceptanceMode" | "newToken" | "fenceAuthority" | "fenceAuthorityTtlMs"> & { newFenceId?: () => string } = {}) {
  const attempts = opts.casAttempts ?? 8;
  if (!Number.isSafeInteger(attempts) || attempts < 1 || attempts > 64) throw new LedgerUnavailableError("ledger_s3_options_refused");
  const parallel = opts.parallel ?? PARALLEL;
  if (!Number.isSafeInteger(parallel) || parallel < 1 || parallel > 64) throw new LedgerUnavailableError("ledger_s3_options_refused");
  const nowMs = opts.nowMs ?? Date.now;
  const sleep = opts.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const random = opts.random ?? Math.random;
  const backoff = (attempt: number) => sleep(backoffMs(attempt, random));

  const keysFor = (tenant: LedgerTenant) => {
    try { assertTenantSegment(keyRoot, tenant.orgId); } catch { throw new LedgerUnavailableError("ledger_tenant_not_a_segment"); }
    if (!str(tenant.userId) || typeof tenant.workspaceId !== "string") throw new LedgerUnavailableError("ledger_input_refused");
    return s3LedgerKeys(keyRoot, tenant);
  };
  async function readFence(key: string): Promise<FenceRead> {
    const got = await readDoc(store, key, validFence, "ledger_fence_invalid");
    return got ? { state: "present", fence: normalizedFence(got.doc), version: got.version } : { state: "absent" };
  }

  /** CAS edit of the fence, as async-admission.ts editJournal. `edit` returns null for "no change". */
  async function editFence<T>(key: string, edit: (f: FenceDoc) => { next: FenceDoc | null; result: T }): Promise<T> {
    for (let attempt = 0; attempt < attempts; attempt++) {
      const read = await readFence(key);
      const base = read.state === "present" ? structuredClone(read.fence) : newFence(opts.newFenceId);
      const prior = base.version;
      const { next, result } = edit(base);
      if (!next) return result;
      next.version = prior + 1;
      next.v = next.pending && Object.keys(next.pending).length > 0 ? 2 : 1;
      if (await casPut(store, key, next, read.state === "present" ? read.version : undefined)) return result;
      await backoff(attempt);
    }
    throw new LedgerUnavailableError("ledger_fence_contended");
  }

  const readIndex = (key: string) => readDoc(store, key, validIndex, "ledger_revision_index_invalid");

  /** Merge entries into one origin's index shard (see the header). `fence` is the caller's latest fence read. */
  function mergeIndex(key: string, fence: FenceDoc, originId: string, entries: IndexEntryInput[]): Promise<void> {
    return mergeIndexBatches(key, fence, originId, [entries]);
  }

  /**
   * One read-CAS of a shard for several merges in order: each batch is chosen within itself as one mergeIndex call
   * chooses, then applied to the result of the batches before it under the stored-vs-incoming rule, exactly as
   * `batches.length` sequential mergeIndex calls under the same fence would leave the shard, with one write.
   */
  async function mergeIndexBatches(key: string, fence: FenceDoc, originId: string, batches: IndexEntryInput[][]): Promise<void> {
    const shard = /\/r=([0-9a-f]{3})\.json$/.exec(key)?.[1];
    if (!shard) throw new LedgerUnavailableError("ledger_input_refused");
    const chosen: Map<string, IndexEntryInput>[] = [];
    for (const entries of batches) {
      const best = new Map<string, IndexEntryInput>();
      for (const r of entries) {
        const cur = best.get(r.recordId);
        checkIndexEntryInput(r);
        // Highest revision; at an equal one a full entry before a revision-only one, then revisionId byte order.
        const better = !cur || r.revision > cur.revision || (r.revision === cur.revision && (cur.revisionId === null
          ? r.revisionId !== null || (r.digest !== null && cur.digest === null)
          : r.revisionId !== null && byteCompare(r.revisionId, cur.revisionId) < 0));
        if (better) best.set(r.recordId, r);
      }
      for (const r of best.values()) if (revisionShard(r.recordId) !== shard) throw new LedgerUnavailableError("ledger_input_refused");
      chosen.push(best);
    }
    for (let attempt = 0; attempt < attempts; attempt++) {
      const got = await readIndex(key);
      if (got && (got.doc.originId !== originId || got.doc.shard !== shard)) throw new LedgerUnavailableError("ledger_revision_index_invalid");
      const map = new Map<string, IndexEntry>(got ? Object.entries(got.doc.records) : []);
      let changed = false;
      for (const [id, e] of map) if (entryForgotten(fence, originId, e)) { map.delete(id); changed = true; }
      for (const best of chosen) {
        for (const [id, r] of best) {
          const n: IndexEntry = [r.revision, r.revisionId, r.digest, r.sessionKey, r.epoch, r.resets];
          if (entryForgotten(fence, originId, n)) continue; // these records predate a control: never stored
          const s = map.get(id);
          let take: boolean;
          if (!s) take = true;
          else if (s[3] === n[3] && (s[4] !== n[4] || s[5] !== n[5])) take = genNewer({ epoch: n[4], resets: n[5] }, { epoch: s[4], resets: s[5] });
          else take = n[0] > s[0]; // #250: an equal revision keeps the stored entry, whichever session wrote it
          if (take) { map.set(id, n); changed = true; }
        }
      }
      if (!changed) return;
      const doc: IndexDoc = { v: 1, originId, shard, records: Object.fromEntries(map) };
      if (await casPut(store, key, doc, got?.version)) return;
      await backoff(attempt);
    }
    throw new LedgerUnavailableError("ledger_revision_contended");
  }

  const readOwner = (key: string) => readDoc(store, key, validOwner, "ledger_owner_invalid");

  /**
   * Register a session's ownership (ingest_session_ownership) at `doc`'s generation. The stub keeps the OLDEST
   * generation of its current epoch: it moves only to a newer epoch (a disable, or a finished reset, made the old
   * one irrelevant), never forward in resets alone, so an unfinished reset still lists the pre-reset claim.
   */
  async function registerOwner(key: string, doc: OwnerDoc): Promise<void> {
    for (let attempt = 0; attempt < attempts; attempt++) {
      const got = await readOwner(key);
      if (got) {
        if (got.doc.originId !== doc.originId || got.doc.source !== doc.source || got.doc.sessionId !== doc.sessionId) throw new LedgerUnavailableError("ledger_owner_invalid");
        if (got.doc.machineId !== undefined && doc.machineId !== undefined && got.doc.machineId !== doc.machineId) throw new LedgerUnavailableError("ledger_owner_invalid");
        if (got.doc.epoch >= doc.epoch) {
          // Same or older generation: keep the stored one, only binding its machine when it has none yet.
          if (got.doc.machineId !== undefined || doc.machineId === undefined) return;
          if (await casPut(store, key, { ...got.doc, machineId: doc.machineId }, got.version)) return;
          await backoff(attempt);
          continue;
        }
      }
      const next: OwnerDoc = got?.doc.machineId !== undefined && doc.machineId === undefined ? { ...doc, machineId: got.doc.machineId } : doc;
      if (await casPut(store, key, next, got?.version)) return;
      await backoff(attempt);
    }
    throw new LedgerUnavailableError("ledger_owner_contended");
  }

  /**
   * Arm the session's marker. A marker already there may be one the sweeper has finished (its `.done/<hash>` record
   * written), and the canonical objects this commit wrote came AFTER that erase, so a present marker is re-armed: its
   * content is replaced (If-Match) with a strictly later `atMs`, which is a new content hash the sweeper has no
   * completion for. Re-arming one the sweeper has not reached yet costs one extra erase pass, never a lost one.
   */
  async function writeRearm(key: string, marker: { originId: string; source: string; sessionId: string; machineId: string; workspaceId?: string }): Promise<void> {
    for (let attempt = 0; attempt < attempts; attempt++) {
      let got: { doc: RearmDoc; version: ObjectVersion } | null;
      try {
        got = await readDoc(store, key, validRearm, "ledger_rearm_invalid");
      } catch (error) {
        if (!(error instanceof LedgerUnavailableError) || error.code !== "ledger_rearm_invalid") throw error;
        // A corrupt marker (the sweeper reports it, `corrupt`) is replaced by a valid one, so it is erased again and
        // never wedges this session's commits. Still If-Match on the version just seen.
        let meta;
        try { meta = await store.head(objectKey(key)); } catch (e) { throw storeFailure(e); }
        if (meta && await casPut(store, key, { v: 1, ...marker, atMs: nowMs() }, meta.version)) return;
        await backoff(attempt);
        continue;
      }
      const atMs = got ? Math.max(nowMs(), got.doc.atMs + 1) : nowMs();
      if (await casPut(store, key, { v: 1, ...marker, atMs }, got?.version)) return;
      await backoff(attempt);
    }
    throw new LedgerUnavailableError("ledger_rearm_contended");
  }

  const readBatch = (key: string) => readDoc(store, key, validBatch, "ledger_batch_record_invalid");

  /** Every owner stub of a user (LIST + GET, 8 at a time). A corrupt stub is `ledger_owner_invalid`; a store error is coded. */
  async function listOwners(keys: ReturnType<typeof s3LedgerKeys>): Promise<OwnerDoc[]> {
    const out: OwnerDoc[] = [];
    const prefix = keys.ownersRoot + "/";
    let cursor: string | undefined;
    try {
      do {
        const page = await store.list(objectKey(keys.ownersRoot), cursor);
        const docs = await mapLimit(page.items.map((i) => String(i.key)).filter((k) => k.startsWith(prefix)), RESET_READS, async (k) => (await readOwner(k))?.doc);
        for (const d of docs) if (d) out.push(d);
        cursor = page.nextCursor;
      } while (cursor);
    } catch (error) {
      throw storeFailure(error);
    }
    return out;
  }

  /** The revision-index shards `records` fall in (as the claim reads them), keyed by shard key. */
  async function readShards(originId: string, keys: ReturnType<typeof s3LedgerKeys>, records: ClaimInput["records"]): Promise<Map<string, IndexDoc["records"]>> {
    const shardKeys = [...new Set(records.map((r) => keys.revisions(originId, r.recordId)))];
    const loaded = await mapLimit(shardKeys, parallel, async (k) => {
      const doc = (await readIndex(k))?.doc;
      if (doc && doc.originId !== originId) throw new LedgerUnavailableError("ledger_revision_index_invalid");
      return [k, doc?.records ?? {}] as const;
    });
    return new Map(loaded.map(([k, recs]) => [k, recs]));
  }

  return { attempts, parallel, backoff, nowMs, keysFor, readFence, editFence, readIndex, mergeIndex, mergeIndexBatches, readOwner, registerOwner, listOwners, writeRearm, readBatch, readShards };
}

export function s3Ledger(store: ObjectStore, keyRoot: string, opts: S3LedgerOptions = {}): Ledger {
  if (opts.acceptanceMode === "buffered") throw new LedgerUnavailableError("ledger_s3_mode_refused");
  const io = s3LedgerObjects(store, keyRoot, opts);
  const { attempts, parallel, backoff, nowMs, keysFor, readFence, editFence, readIndex, mergeIndex, readOwner, registerOwner, writeRearm } = io;
  const newToken = opts.newToken ?? randomUUID;
  const configuredCanonical = opts.committedDiscovery ? { ...opts.committedDiscovery.canonical } : undefined;
  if (configuredCanonical && !validCanonical(configuredCanonical)) throw new LedgerUnavailableError("ledger_s3_options_refused");
  const discoveryCanonical = configuredCanonical ? { provider: configuredCanonical.provider, bucket: configuredCanonical.bucket, keyRoot: configuredCanonical.keyRoot } : undefined;
  const claimCompletesResets = opts.claimCompletesResets ?? true;
  /** logModeGuard: the stream's log mode marker, read beside the first reads; absent when the guard is off. */
  const logModeRead = (tenant: LedgerTenant, originId: string): Promise<boolean> =>
    opts.logModeGuard
      // Log mode: entry 0 exists and no close marker (an operator rollback hands the stream back to legacy).
      ? Promise.all([store.head(objectKey(logKeys(keyRoot, tenant, originId).entry(0))), store.head(objectKey(logKeys(keyRoot, tenant, originId).closed))])
        .then(([zero, closed]) => zero !== undefined && closed === undefined, () => { throw new LedgerUnavailableError("ledger_log_mode_unreadable"); })
      : Promise.resolve(false);
  const refuseLogMode = (r: PromiseSettledResult<boolean>) => {
    if (r.status === "rejected") throw r.reason;
    if (r.value) throw new LedgerUnavailableError("ledger_stream_log_mode");
  };
  const authorityTtl = opts.fenceAuthorityTtlMs ?? 60_000;
  if (!count(authorityTtl)) throw new LedgerUnavailableError("ledger_s3_options_refused");
  if (opts.ledgerHome && (opts.fenceAuthority !== "required" || !str(opts.ledgerHome.expect))) throw new LedgerUnavailableError("ledger_s3_options_refused");
  /** Per org: until when a valid marker read is trusted. Bounded (cleared when full): only a cache. */
  const authorityUntil = new Map<string, number>();

  /**
   * Fail closed: no admission for an org without a valid fence-authority marker (FenceAuthorityDoc): its own
   * per-org marker, or else the deployment-wide one. A present-but-invalid per-org marker refuses outright.
   */
  async function requireFenceAuthority(orgId: string): Promise<void> {
    if (opts.fenceAuthority !== "required") return;
    const now = nowMs();
    if (now < (authorityUntil.get(orgId) ?? -Infinity)) return;
    // The deployment-wide stop first: present (valid or not) refuses every org.
    if (await readDoc(store, fenceAuthorityStopKey(keyRoot), validFenceAuthorityStop, "ledger_fence_authority_stopped"))
      throw new LedgerUnavailableError("ledger_fence_authority_stopped");
    const org = await readDoc(store, orgFenceAuthorityKey(keyRoot, orgId), validOrgFenceAuthority, "ledger_fence_authority_invalid");
    if (org) {
      if (org.doc.orgId !== orgId) throw new LedgerUnavailableError("ledger_fence_authority_org_mismatch");
    } else if (!(await readDoc(store, fenceAuthorityKey(keyRoot), validFenceAuthority, "ledger_fence_authority_invalid"))) {
      throw new LedgerUnavailableError("ledger_fence_authority_missing");
    }
    if (opts.ledgerHome) {
      const home = await readDoc(store, ledgerHomeKey(keyRoot), validLedgerHome, "ledger_home_invalid");
      const verdict = ledgerHomeVerdict(home?.doc ?? null, opts.ledgerHome.expect, opts.ledgerHome.required);
      if (verdict !== "ok") throw new LedgerUnavailableError(verdict);
    }
    if (authorityUntil.size >= 10_000) authorityUntil.clear();
    authorityUntil.set(orgId, now + authorityTtl);
  }

  const unsupported = (name: string) => async (): Promise<never> => { throw new LedgerUnavailableError(`ledger_s3_unsupported_${name}`); };

  function checkClaimInput(input: ClaimInput): void {
    if (input.custody) throw new LedgerUnavailableError("ledger_s3_custody_unsupported");
    if (input.acquisition !== undefined) throw new LedgerUnavailableError("ledger_s3_acquisition_unsupported");
    if (!mapKey(input.originId) || !str(input.batchId) || typeof input.batchDigest !== "string" || !HEX64.test(input.batchDigest)
      || typeof input.receiptId !== "string" || !/^rhr_[0-9a-f]{64}$/.test(input.receiptId) || !Array.isArray(input.sessions) || !input.sessions.every(pairOk))
      throw new LedgerUnavailableError("ledger_input_refused");
    checkRecords(input.records);
  }
  // The marker must stand before either commit path retires an interrupted writer.
  // Keep the original raw group and generation; layout-normalized aliases are not ownership.
  async function rearmWrittenGroups(tenant: LedgerTenant, originId: string, snapshot: Pick<BatchDoc, "epochs" | "resets">, list: [string, string][]): Promise<void> {
    if (list.some(([s, id]) => !Object.hasOwn(snapshot.epochs, sessionKeyHash(s, id))))
      throw new LedgerUnavailableError("ledger_batch_record_invalid");
    const keys = keysFor(tenant), machineId = liveMachineId(tenant.workspaceId, originId, tenant.userId);
    await mapLimit(list, parallel, async ([s, id]) => {
      await writeRearm(keys.rearm(originId, s, id), { originId, source: s, sessionId: id, machineId, workspaceId: tenant.workspaceId });
      await registerOwner(keys.owner(originId, s, id), { v: 1, originId, source: s, sessionId: id,
        epoch: snapshot.epochs[sessionKeyHash(s, id)]!, resets: snapshot.resets, machineId });
    });
  }

  function checkRecords(records: LedgerRecord[]): void {
    if (!Array.isArray(records) || !records.every((r) => isObject(r) && str(r.source) && (r.sessionId === null || str(r.sessionId)) && str(r.recordId) && str(r.revisionId)
      && Number.isSafeInteger(r.revision) && r.revision >= 1 && typeof r.digest === "string" && HEX64.test(r.digest)))
      throw new LedgerUnavailableError("ledger_input_refused");
  }

  /**
   * The revision-index shards every record of the batch falls in (a superset of what judge needs: records of a
   * session the fence deletes are read too, and ignored), so they can be read at the same time as the batch record
   * and the fence. Reads only: what judge decides still depends on the fence read of the same attempt.
   */
  async function readShards(input: ClaimInput, keys: ReturnType<typeof s3LedgerKeys>, records: ClaimInput["records"]): Promise<Map<string, IndexDoc["records"]>> {
    const shardKeys = [...new Set(records.map((r) => keys.revisions(input.originId, r.recordId)))];
    const loaded = await mapLimit(shardKeys, parallel, async (k) => {
      const doc = (await readIndex(k))?.doc;
      if (doc && doc.originId !== input.originId) throw new LedgerUnavailableError("ledger_revision_index_invalid");
      return [k, doc?.records ?? {}] as const;
    });
    return new Map(loaded.map(([k, recs]) => [k, recs]));
  }

  /** A selection's fence effect (ingest_apply_selection). `mark` decides an ordered control inside the same fence edit. */
  async function applySelection(input: SelectionInput, control?: OrderedControl): Promise<{ outcome: "applied" | "replay" | "stale"; updated: number }> {
    const mark = control ? orderedMark(control) : undefined;
    if (!mapKey(input.originId) || !Array.isArray(input.sessions) || !input.sessions.every(pairOk) || typeof input.enabled !== "boolean") throw new LedgerUnavailableError("ledger_input_refused");
    const keys = keysFor(input.tenant);
    const pairs = batchPairs(input.sessions, []);
    if (input.enabled) {
      // Lift the tombstone. The disable that set it bumped the session's epoch, so its old revisions stay
      // forgotten (a stale entry generation) and the next upload writes them again.
      return editFence<{ outcome: "applied" | "replay" | "stale"; updated: number }>(keys.fence, (f) => {
        const decided = mark?.(f);
        if (decided && decided !== "apply") return { next: null, result: { outcome: decided.outcome, updated: decided.result } };
        const want = new Set(pairs.map(([s, id]) => pairId(s, id)));
        const before = own(f.deleted, input.originId) ?? [];
        const after = before.filter(([s, id]) => !want.has(pairId(s, id)));
        const updated = before.length - after.length;
        if (after.length) f.deleted[input.originId] = after; else delete f.deleted[input.originId];
        if (control) finishOrdered(f, control, updated);
        return { next: updated > 0 || control ? f : null, result: { outcome: "applied" as const, updated } };
      });
    }
    const decided = await editFence<Decision>(keys.fence, (f) => {
      const d = mark?.(f);
      if (d && d !== "apply") return { next: null, result: d };
      const { changed } = applyFenceChange(f, { deletions: [{ originId: input.originId, sessions: pairs }] });
      if (control) finishOrdered(f, control, pairs.length);
      return { next: changed || control ? f : null, result: "apply" as const };
    });
    if (decided !== "apply") return { outcome: decided.outcome, updated: decided.result };
    // The epoch bump already forgot the sessions' revisions (their entries are now a stale generation). The
    // count is the sessions fenced: SQL's revision-row count has no S3 equivalent without reading every shard.
    return { outcome: "applied", updated: pairs.length };
  }

  /**
   * A reset (ingest_apply_reset). Begin: record the request id, resets + 1, lastResetAtMs (applyFenceChange).
   * Then finishResets. A finished request id replays its count.
   */
  async function applyReset(tenant: LedgerTenant, requestId: string, control?: OrderedControl): Promise<{ outcome: "applied" | "replay" | "stale"; deleted: number }> {
    const mark = control ? orderedMark(control, requestId) : undefined;
    if (!mapKey(requestId)) throw new LedgerUnavailableError("ledger_input_refused");
    const keys = keysFor(tenant);
    const atMs = nowMs();
    let resetsSeen = 0;
    const begun = await editFence<Decision>(keys.fence, (f) => {
      // After applyFenceChange below this includes this reset; the last call is the fence the CAS decided on.
      resetsSeen = f.resets;
      const d = mark?.(f);
      if (d && d !== "apply") return { next: null, result: d };
      const prior = own(f.resetRequests, requestId);
      // Finished (by this request's earlier attempt, or by a claim or another reset): replay, closing the ordered mark.
      if (typeof prior === "number") return { next: control && finishOrdered(f, control, prior) ? f : null, result: { outcome: "replay" as const, result: prior } };
      // Begun by an earlier attempt that stopped part way: finish it (the ordered mark, if any, is kept).
      if (prior === null) return { next: control ? f : null, result: "apply" as const };
      applyFenceChange(f, { reset: { requestId, atMs, result: null } });
      resetsSeen = f.resets;
      return { next: f, result: "apply" as const };
    });
    // Before the reset completes or answers, on every answer: a retry of a reset whose erase failed erases again.
    if (opts.resetLogErase) await opts.resetLogErase(tenant, resetsSeen);
    if (begun !== "apply") return { outcome: begun.outcome, deleted: begun.result };
    if (opts.resetBeginOnly) return { outcome: "applied", deleted: 0 };
    const n = await finishResets(keys, requestId, control);
    return { outcome: "applied", deleted: n };
  }

  /**
   * Finish every reset that was running when the owner stubs are listed: tombstone each session claimed at a
   * reset count BELOW the begun count whose epoch has not moved (not disabled or already tombstoned), give each of
   * those resets the count, and advance `resetsCompleted` in the SAME CAS, so no entry is forgotten before its
   * session is tombstoned. Overlapping or interrupted resets all converge here; a reset begun after the listing
   * stays running for its own retry or the next claim. Returns `requestId`'s count (or the count tombstoned).
   */
  async function finishResets(keys: ReturnType<typeof s3LedgerKeys>, requestId?: string, control?: OrderedControl): Promise<number> {
    const read = await readFence(keys.fence);
    if (read.state === "absent") throw new LedgerUnavailableError("ledger_fence_invalid"); // a begun reset wrote it
    const now = read.fence;
    const runningAtList = Object.entries(now.resetRequests).filter(([, v]) => v === null).map(([k]) => k);
    const owned: OwnerDoc[] = [];
    let cursor: string | undefined;
    const prefix = keys.ownersRoot + "/";
    try {
      do {
        const page = await store.list(objectKey(keys.ownersRoot), cursor);
        const docs = await mapLimit(page.items.map((i) => String(i.key)).filter((k) => k.startsWith(prefix)), RESET_READS, async (k) => {
          // A corrupt stub fails the completion (fail closed: it could be an owned session), never silently skipped.
          try { return (await readOwner(k))?.doc; } catch (error) {
            if (error instanceof LedgerUnavailableError && error.code === "ledger_owner_invalid") throw new LedgerUnavailableError("ledger_reset_owner_invalid");
            throw error;
          }
        });
        for (const d of docs) {
          if (!d || !mapKey(d.originId)) continue;
          if (d.resets < now.resets && d.epoch === fenceEpoch(now, d.originId, sessionKeyHash(d.source, d.sessionId)) && !isDeleted(now, d.originId, d.source, d.sessionId)) owned.push(d);
        }
        cursor = page.nextCursor;
      } while (cursor);
    } catch (error) {
      throw storeFailure(error);
    }
    return editFence<number>(keys.fence, (f) => {
      const prior = requestId === undefined ? undefined : own(f.resetRequests, requestId);
      if (typeof prior === "number") return { next: control && finishOrdered(f, control, prior) ? f : null, result: prior };
      // Only what is still as listed: a session disabled, re-enabled or tombstoned since moved its epoch.
      const still = owned.filter((d) => fenceEpoch(f, d.originId, sessionKeyHash(d.source, d.sessionId)) === d.epoch);
      const byOrigin = new Map<string, [string, string][]>();
      for (const d of still) byOrigin.set(d.originId, [...(byOrigin.get(d.originId) ?? []), [d.source, d.sessionId]]);
      const { newlyDeleted } = applyFenceChange(f, { deletions: [...byOrigin].map(([originId, sessions]) => ({ originId, sessions })) });
      const n = new Set(newlyDeleted.map(([, s, id]) => pairId(s, id))).size;
      let changed = newlyDeleted.length > 0;
      for (const id of runningAtList) if (own(f.resetRequests, id) === null) { f.resetRequests[id] = n; changed = true; }
      if (f.resetsCompleted < now.resets) { f.resetsCompleted = now.resets; changed = true; }
      if (control) changed = finishOrdered(f, control, n) || changed;
      // Another reset's ordered mark: close it only if THAT reset was running at this listing (its tombstones are
      // the ones just landed). A mark without a request id, or of a reset begun after the listing, stays open.
      else if (f.ordered && f.ordered.kind === "reset" && f.ordered.result === null && f.ordered.requestId !== undefined
        && runningAtList.includes(f.ordered.requestId) && typeof own(f.resetRequests, f.ordered.requestId) === "number") { f.ordered.result = n; changed = true; }
      const mine = requestId === undefined ? n : own(f.resetRequests, requestId) ?? n;
      return { next: changed ? f : null, result: typeof mine === "number" ? mine : n };
    });
  }

  /**
   * The ordered-control decision kept in the fence. SQL stays the ordering authority while controls
   * dual-write (decision 0005 "Controls"), so this only dedupes: a lower version of the same epoch is stale,
   * the same version replays (another digest refuses), anything higher applies.
   */
  const orderedMark = (control: OrderedControl, requestId?: string) => (f: FenceDoc): "apply" | { outcome: "replay" | "stale"; result: number } => {
    const o = f.ordered;
    if (o && o.epoch === control.epoch) {
      const cur = BigInt(o.version), v = BigInt(control.version);
      if (v < cur) return { outcome: "stale", result: 0 };
      if (v === cur) {
        if (o.digest !== control.digest || o.kind !== control.kind) throw new LedgerUnavailableError("ledger_control_conflict");
        if (o.result !== null) return { outcome: "replay", result: o.result };
        return "apply"; // begun, not finished: finish it (every step is idempotent)
      }
    }
    f.ordered = { epoch: control.epoch, version: control.version, digest: control.digest, kind: control.kind, result: null, ...(requestId !== undefined ? { requestId } : {}) };
    return "apply";
  };

  /** Record an applied ordered control's count (its replay answer). True when the fence changed. */
  const finishOrdered = (f: FenceDoc, control: OrderedControl, n: number): boolean => {
    const o = f.ordered;
    if (!o || o.epoch !== control.epoch || o.version !== control.version || o.result !== null) return false;
    o.result = n;
    return true;
  };

  return {
    frozenWitness: unsupported("frozen_witness"),
    frozenReceipt: unsupported("frozen_receipt"),
    sourceControlBegin: unsupported("source_control"),
    sourceControlComplete: unsupported("source_control"),
    privacyAuthorityBegin: unsupported("privacy_authority"),
    privacyAuthorityComplete: unsupported("privacy_authority"),
    prepareBufferStage: unsupported("buffered"),
    commitBuffered: unsupported("buffered"),
    fanoutFence: unsupported("staged_fanout"),
    commitRevisions: unsupported("staged_fanout"),
    registerBabysitterRetention: unsupported("babysitter_retention"),
    babysitterRetentionWritten: unsupported("babysitter_retention"),

    ...(discoveryCanonical ? { committedDiscovery: true as const } : {}),

    async claim(input: ClaimInput): Promise<ClaimResult> {
      checkClaimInput(input);
      const keys = keysFor(input.tenant);
      await requireFenceAuthority(input.tenant.orgId);
      const batchKey = keys.batch(input.originId, input.batchId);
      for (let attempt = 0; attempt < attempts; attempt++) {
        // (a) and (b) read at once: the batch record and the fence. Independent reads (the claim's own CAS below,
        // and the commit's fence recheck, decide), so only the latency changes. Settled before either result is
        // used, so a failure is answered in the same order as sequential reads would: the batch record's first.
        // The index shards (c) are read only after both, and only for records the fence has not deleted: a replay
        // or a batch-id 409 reads no shard, and a deleted session's shard (even a corrupt one) never fails a batch.
        const [storedR, readR, modeR] = await Promise.allSettled([
          readDoc(store, batchKey, validBatch, "ledger_batch_record_invalid"), readFence(keys.fence), logModeRead(input.tenant, input.originId)]);
        // A stream in log mode is never claimed here (logModeGuard): its log is the only writer.
        refuseLogMode(modeR);
        if (storedR.status === "rejected") throw storedR.reason;
        const stored = storedR.value;
        // (a) A known batch id: its receipt, a resume, or a batch-id 409.
        if (stored) {
          if (stored.doc.originId !== input.originId || stored.doc.batchId !== input.batchId) throw new LedgerUnavailableError("ledger_batch_record_invalid");
          if (stored.doc.discovery && (stored.doc.discovery.candidate.batchKey !== batchKey
            || stored.doc.discovery.candidate.tenant.orgId !== input.tenant.orgId
            || stored.doc.discovery.candidate.tenant.workspaceId !== input.tenant.workspaceId || stored.doc.discovery.candidate.tenant.userId !== input.tenant.userId))
            throw new LedgerUnavailableError("ledger_batch_record_invalid");
          if (stored.doc.digest !== input.batchDigest) return { kind: "batch_conflict", currentDigest: stored.doc.digest };
          if (stored.doc.state === "committed") return { kind: "replay", receiptId: stored.doc.receiptId };
        }
        // (b) + (c): the fence, then the stored revisions of what is left.
        if (readR.status === "rejected") throw readR.reason;
        let read = readR.value;
        // Discovery recovery needs a stable incarnation even before the first privacy control.
        // Create-only anchoring preserves the existing ABA refusal; a racing control wins its CAS.
        if (discoveryCanonical && read.state === "absent") {
          await casPut(store, keys.fence, newFence(), undefined);
          read = await readFence(keys.fence);
          if (read.state === "absent") { await backoff(attempt); continue; }
        }
        const fence = admissionView(read);
        // An ordered reset SQL has not decided yet (s3ControlMirror): no claim until its verdict lands (fail closed).
        if (hasPendingReset(fence)) throw new LedgerUnavailableError("ledger_control_pending");
        // A reset begun but not finished (it crashed, or is still running): finish it before judging, so a reset is
        // never left half done by a client that stopped retrying, then claim again (backed off, with jitter: many
        // claims may race to finish it). A completion that fails (a corrupt owner stub, a store error) fails only
        // the completion: this claim goes on against the fence as it is, and the reset's own retry reports the code.
        if (claimCompletesResets && fence.resets > fence.resetsCompleted && attempt < attempts - 1) {
          let finished = false;
          try { await finishResets(keys); finished = true; } catch (error) { if (!(error instanceof LedgerUnavailableError)) throw error; }
          if (finished) { await backoff(attempt); continue; }
        }
        const judged = judge(input, keys, fence, await readShards(input, keys, liveRecords(input, fence)));
        if (judged.twins > 0) return { kind: "revision_conflict", conflicts: judged.conflicts, count: judged.twins };
        // A pre-feature pending attempt has no durable original write set. Enabling discovery
        // cannot reconstruct it from revision indexes that may already include its own merge.
        if (discoveryCanonical && stored && stored.doc.discoveryStale === undefined && liveRecords(input, fence).length > 0)
          throw new LedgerUnavailableError("ledger_discovery_legacy_pending");
        if (stored?.doc.discoveryStale !== undefined && !discoveryCanonical) throw new LedgerUnavailableError("ledger_discovery_required");
        if (stored?.doc.discoveryStale !== undefined && discoveryCanonical
          && !sameCanonical(stored.doc.discoveryCanonical, discoveryCanonical))
          throw new LedgerUnavailableError("ledger_discovery_canonical_mismatch");
        // Revision indexes cannot tell whether an interrupted attempt wrote its canonical bytes.
        // The writer's batch-digest window is finite, so never run it again from a stale mask.
        // A persisted intent proves the original writer completed; resume that exact commit/token.
        const recoveringDiscovery = stored?.doc.discoveryStale !== undefined && liveRecords(input, fence).length > 0;
        if (recoveringDiscovery) {
          const previous = stored!.doc;
          if (!previous.discovery) throw new LedgerUnavailableError("ledger_discovery_recovery_unproven");
          const proof = previous.discovery.candidate;
          const ordinals = previous.discoveryMembership?.writtenRecordOrdinals;
          if (!ordinals) throw new LedgerUnavailableError("ledger_discovery_membership_unproven");
          if (ordinals.some((i) => i >= input.records.length)) throw new LedgerUnavailableError("ledger_batch_record_invalid");
          const groups = discoveryRecordGroups(ordinals.map((i) => input.records[i]!), "ledger_batch_record_invalid");
          const captured = new Set(proof.manifests.map((r) => { const loc = parseSessionKey(r.key);
            if (!loc) throw new LedgerUnavailableError("ledger_batch_record_invalid");
            return JSON.stringify([loc.harness, loc.sessionId]); }));
          if (captured.size !== groups.size || [...captured].some((g) => !groups.has(g)))
            throw new LedgerUnavailableError("ledger_batch_record_invalid");
          const capturedPairs = [...groups.values()].filter((raw): raw is [string, string] => raw !== null);
          const rawEpochs = new Set(capturedPairs.map(([source, id]) => sessionKeyHash(source, id)));
          if (rawEpochs.size !== Object.keys(proof.epochs).length || Object.keys(proof.epochs).some((k) => !rawEpochs.has(k)))
            throw new LedgerUnavailableError("ledger_batch_record_invalid");
          if (previous.fenceInstance !== instanceOf(read) || previous.resets !== fence.resets
            || capturedPairs.some(([source, id]) =>
              !judged.deletedSet.has(pairId(source, id)) && previous.epochs[sessionKeyHash(source, id)] !== fenceEpoch(fence, input.originId, sessionKeyHash(source, id))))
            throw new LedgerUnavailableError("ledger_discovery_recovery_fenced");
          if (proof.canonical.provider !== discoveryCanonical!.provider || proof.canonical.bucket !== discoveryCanonical!.bucket
            || proof.canonical.keyRoot !== discoveryCanonical!.keyRoot)
            throw new LedgerUnavailableError("ledger_discovery_canonical_mismatch");
          if (previous.discoveryStale!.some((i) => i >= input.records.length)) throw new LedgerUnavailableError("ledger_batch_record_invalid");
          return { kind: "resume", claimToken: proof.claimToken, deleted: judged.deleted, stale: [...previous.discoveryStale!], resets: previous.resets,
            discoveryRecovery: { manifests: proof.manifests.map((r) => ({ ...r, version: { ...r.version } })),
              recordOrdinals: [...ordinals] } };
        }
        const recoveredStale = judged.stale;
        if (recoveredStale.some((i) => i >= input.records.length)) throw new LedgerUnavailableError("ledger_batch_record_invalid");
        const fast = judged.fast;
        const pairs = batchPairs(input.sessions, input.records);
        let rearmed = 0;
        if (fast && stored?.doc.discoveryStale !== undefined) {
          // No live records remain, but an earlier writer may have landed bytes AFTER
          // the eraser finished and stopped before persisting its first intent. Rearm
          // the complete original potential write set before replacing its pending claim.
          const ordinals = stored.doc.discoveryWriteOrdinals;
          if (!ordinals) throw new LedgerUnavailableError("ledger_discovery_membership_unproven");
          if (stored.doc.discoveryRecordCount !== input.records.length || ordinals.some((i) => i >= input.records.length))
            throw new LedgerUnavailableError("ledger_batch_record_invalid");
          const written = batchPairs([], ordinals.map((i) => input.records[i]!));
          await rearmWrittenGroups(input.tenant, input.originId, stored.doc, written);
          rearmed = written.length;
          // Marker IO can overlap a re-enable/reset. Rejudge any relevant movement
          // rather than ACK using the all-deleted view from before that IO.
          const again = await readFence(keys.fence), next = admissionView(again);
          if (instanceOf(again) !== instanceOf(read) || next.resets !== fence.resets || hasPendingReset(next)
            || pairs.some(([s, id]) => fenceEpoch(next, input.originId, sessionKeyHash(s, id)) !== fenceEpoch(fence, input.originId, sessionKeyHash(s, id))
              || isDeletedForAdmission(next, input.originId, s, id) !== isDeletedForAdmission(fence, input.originId, s, id))) {
            await backoff(attempt); continue;
          }
        }
        if (!fast) {
          // (c') Ownership (ingest_session_ownership) BEFORE any canonical write: a reset that begins after this
          // lists these sessions. Then the fence again: if it moved meanwhile (a reset could have listed before
          // the stubs landed), claim again under the new fence rather than carry a generation it outran.
          const live = pairs.filter(([s, id]) => !judged.deletedSet.has(pairId(s, id)));
          await mapLimit(live, parallel, ([s, id]) => {
            const [, epoch, resets] = recordGeneration(fence, input.originId, s, id);
            return registerOwner(keys.owner(input.originId, s, id), { v: 1, originId: input.originId, source: s, sessionId: id, epoch, resets,
              machineId: liveMachineId(input.tenant.workspaceId, input.originId, input.tenant.userId) });
          });
          // Claim again only if the fence moved in a way that touches THIS claim (a reset, or one of its sessions'
          // epoch or deletion), never for an unrelated edit, so other sessions' controls cannot starve it.
          // A recreated fence (another instance) is rechecked in full at commit, as any snapshot mismatch is.
          const again = await readFence(keys.fence);
          const next = admissionView(again);
          if (next.resets !== fence.resets || pairs.some(([s, id]) => {
            const k = sessionKeyHash(s, id);
            return fenceEpoch(next, input.originId, k) !== fenceEpoch(fence, input.originId, k) || isDeletedForAdmission(next, input.originId, s, id) !== isDeletedForAdmission(fence, input.originId, s, id);
          })) { await backoff(attempt); continue; }
        }
        // (d) The claim; committed at once when nothing needs writing (replay_fast).
        const token = fast ? null : newToken();
        const epochs: Record<string, number> = {};
        for (const [s, id] of pairs) { const k = sessionKeyHash(s, id); epochs[k] = fenceEpoch(fence, input.originId, k); }
        const doc: BatchDoc = { v: 1, originId: input.originId, batchId: input.batchId, digest: input.batchDigest, receiptId: input.receiptId,
          state: fast ? "committed" : "pending", claimToken: token, fenceVersion: fence.version, fenceInstance: instanceOf(read), resets: fence.resets, epochs,
          ...(discoveryCanonical && !fast ? { discoveryStale: recoveredStale, discoveryCanonical: { ...discoveryCanonical }, discoveryRecordCount: input.records.length,
            discoveryWriteOrdinals: input.records.flatMap((r, i) => !recoveredStale.includes(i)
              && (r.sessionId === null || !judged.deletedSet.has(pairId(r.source, r.sessionId))) ? [i] : []) } : {}) };
        // A lost create or CAS is a concurrent claim of this batch id: answer as a retry would.
        if (!(await casPut(store, batchKey, doc, stored?.version))) { await backoff(attempt); continue; }
        const base = { deleted: judged.deleted, stale: recoveredStale, resets: fence.resets };
        if (fast) return { kind: "replay_fast", ...base, ...(rearmed ? { rearmed } : {}) };
        return { kind: stored ? "resume" : "claimed", claimToken: token!, ...base };
      }
      throw new LedgerUnavailableError("ledger_batch_contended");
    },

    async commit(input: CommitInput): Promise<CommitResult> {
      if (!mapKey(input.originId) || !str(input.batchId) || typeof input.batchDigest !== "string" || !HEX64.test(input.batchDigest)
        || typeof input.claimToken !== "string" || !TOKEN.test(input.claimToken) || typeof input.machineId !== "string" || !/^srv_[0-9a-f]{32}$/.test(input.machineId)
        || !Array.isArray(input.sessions) || !input.sessions.every(pairOk))
        throw new LedgerUnavailableError("ledger_input_refused");
      checkRecords(input.records);
      const keys = keysFor(input.tenant);
      // The re-arm marker names the canonical prefix the sweeper erases: only this tenant's own writer machine.
      if (input.machineId !== liveMachineId(input.tenant.workspaceId, input.originId, input.tenant.userId)) throw new LedgerUnavailableError("ledger_input_refused");
      const batchKey = keys.batch(input.originId, input.batchId);
      // The batch record and the fence read at once. Both reads follow the canonical writes (the caller commits
      // only after them), which is all the fence recheck needs; a batch-record failure is answered first.
      const [storedR, fenceR, modeR] = await Promise.allSettled([readDoc(store, batchKey, validBatch, "ledger_batch_record_invalid"), readFence(keys.fence),
        logModeRead(input.tenant, input.originId)]);
      // A stream switched to log mode between this claim and its commit never gets a legacy commit (logModeGuard).
      refuseLogMode(modeR);
      if (storedR.status === "rejected") throw storedR.reason;
      let stored = storedR.value;
      if (!stored || stored.doc.digest !== input.batchDigest || stored.doc.originId !== input.originId || stored.doc.batchId !== input.batchId)
        throw new LedgerUnavailableError("ledger_no_claim");
      if (stored.doc.discovery && (stored.doc.discovery.candidate.batchKey !== batchKey
        || stored.doc.discovery.candidate.tenant.orgId !== input.tenant.orgId || stored.doc.discovery.candidate.tenant.workspaceId !== input.tenant.workspaceId
        || stored.doc.discovery.candidate.tenant.userId !== input.tenant.userId)) throw new LedgerUnavailableError("ledger_batch_record_invalid");
      if (stored.doc.claimToken !== input.claimToken) throw new LedgerUnavailableError("ledger_attempt_superseded");
      // Already committed by this attempt (a commit retried after its answer was lost): idempotent.
      if (stored.doc.state === "committed") return { rearmed: 0 };
      let snapshot = stored.doc;
      // The claim, not the process that happens to receive commit, chose discovery mode.
      // In particular discoveryStale can exist before the first intent PUT succeeds.
      if (snapshot.discoveryStale !== undefined && !discoveryCanonical) throw new LedgerUnavailableError("ledger_discovery_required");
      if (snapshot.discoveryStale === undefined && discoveryCanonical) throw new LedgerUnavailableError("ledger_discovery_legacy_pending");
      if (snapshot.discovery && !snapshot.discoveryMembership) throw new LedgerUnavailableError("ledger_discovery_membership_unproven");
      if (discoveryCanonical && !sameCanonical(snapshot.discoveryCanonical, discoveryCanonical))
        throw new LedgerUnavailableError("ledger_discovery_canonical_mismatch");
      const pairs = batchPairs(input.sessions, input.records);
      if (pairs.some(([s, id]) => !Object.hasOwn(snapshot.epochs, sessionKeyHash(s, id)))) throw new LedgerUnavailableError("ledger_attempt_mismatch");

      // ingest_attempt_fenced: a session deleted now, or whose epoch or the reset count moved since the claim.
      // Nothing to recheck only when this is the SAME fence object (instance) at the same version.
      const fencedBy = (read: FenceRead) => {
        const fence = admissionView(read);
        const deleted = new Set(admissionDeletedPairs(fence, input.originId).map(([s, id]) => pairId(s, id)));
        if (instanceOf(read) === snapshot.fenceInstance && fence.version === snapshot.fenceVersion) return { fence, fenced: [] as [string, string][], deleted };
        const fenced = pairs.filter(([s, id]) => deleted.has(pairId(s, id)) || fence.resets !== snapshot.resets
          || fenceEpoch(fence, input.originId, sessionKeyHash(s, id)) !== snapshot.epochs[sessionKeyHash(s, id)]);
        return { fence, fenced, deleted };
      };
      // The marker FIRST, so data this commit wrote is always re-erased: then stamp the ownership stub's machine (claims
      // skip deleted sessions, so this commit is the last writer that knows the tenant). A stamp that fails (a corrupt
      // stub, contention) fails the commit AFTER the marker stands; the sweeper derives an unstamped stub's machine
      // (rearm-sweeper.ts derivedMachine). `input.machineId` was checked against the tenant above. The stub keeps its
      // generation (registerOwner); one missing is written at the claim's. Distinct raw workspace ids never share a stub
      // (admissionUserDir hashes the RAW id), so a machine conflict here is a corrupt or forged stub, which it refuses.
      const rearm = (list: [string, string][]) => rearmWrittenGroups(input.tenant, input.originId, snapshot, list);

      // 1. The fence (read above, after the canonical writes), and re-arm markers for what it reached, BEFORE any
      //    index merge.
      if (fenceR.status === "rejected") throw fenceR.reason;
      const first = fencedBy(fenceR.value);
      if (discoveryCanonical && instanceOf(fenceR.value) !== snapshot.fenceInstance) {
        // A recreated fence is not proof of the original writes' privacy generation.
        await rearm(pairs);
        throw new LedgerUnavailableError("ledger_discovery_recovery_fenced");
      }
      await rearm(first.fenced);
      // 2. The written revisions become stored (see mergeIndex), stamped with the CLAIM's generation: a disable or
      //    reset that lands after the fence read makes them stale at once.
      const firstSet = new Set(first.fenced.map(([s, id]) => pairId(s, id)));
      if (discoveryCanonical && input.discoveryManifests !== undefined) {
        const canonical = discoveryCanonical;
        const refs = input.discoveryManifests;
        const ordinals = input.discoveryRecordOrdinals;
        if (!validDiscoveryOrdinals(ordinals) || ordinals.length !== input.records.length || snapshot.discoveryRecordCount === undefined
          || ordinals.some((i) => i >= snapshot.discoveryRecordCount! || snapshot.discoveryStale!.includes(i))) throw new LedgerUnavailableError("ledger_discovery_input_refused");
        const expected = snapshot.discoveryMembership?.writtenRecordOrdinals ?? snapshot.discoveryWriteOrdinals;
        if (!expected) throw new LedgerUnavailableError("ledger_discovery_membership_unproven");
        // Account for the complete original plan or current proof before removing deleted groups.
        if (!coversOrdinals(ordinals, expected)
          || (snapshot.discoveryWriteOrdinals && !coversOrdinals(snapshot.discoveryWriteOrdinals, ordinals)))
          throw new LedgerUnavailableError("ledger_attempt_superseded");
        const allowed = discoveryRecordGroups(input.records);
        if (!Array.isArray(refs) || refs.length > DISCOVERY_MAX_MANIFESTS || !refs.every(validDiscoveryManifest)
          || new Set(refs.map((r) => r.key)).size !== refs.length) throw new LedgerUnavailableError("ledger_discovery_input_refused");
        if (refs.length !== allowed.size) throw new LedgerUnavailableError("ledger_discovery_input_refused");
        const seen = new Set<string>();
        const eligible = refs.filter((r) => {
          const loc = parseSessionKey(r.key);
          if (!loc || loc.prefix !== `${canonical.keyRoot}/${input.tenant.orgId}` || loc.workspaceId !== layoutComponent(input.tenant.workspaceId)
            || loc.machineId !== input.machineId || loc.rest !== "manifest.json" || !allowed.has(JSON.stringify([loc.harness, loc.sessionId])))
            throw new LedgerUnavailableError("ledger_discovery_input_refused");
          const group = JSON.stringify([loc.harness, loc.sessionId]);
          if (seen.has(group)) throw new LedgerUnavailableError("ledger_discovery_input_refused");
          seen.add(group);
          const raw = allowed.get(group);
          if (raw === undefined) throw new LedgerUnavailableError("ledger_discovery_input_refused");
          return raw === null || !firstSet.has(pairId(raw[0], raw[1]));
        }).map((r) => ({ key: r.key, version: { ...r.version }, revision: r.revision })).sort((a, b) => byteCompare(a.key, b.key));
        const deletedReference = (r: CommittedDiscovery["manifests"][number]) => {
          const loc = parseSessionKey(r.key);
          const raw = loc ? allowed.get(JSON.stringify([loc.harness, loc.sessionId])) : undefined;
          return !!raw && firstSet.has(pairId(raw[0], raw[1])) && first.deleted.has(pairId(raw[0], raw[1]))
            && (!snapshot.discovery || Object.hasOwn(snapshot.discovery.candidate.epochs, sessionKeyHash(raw[0], raw[1])));
        };
        // Keep original writer evidence. A deletion may only narrow it after re-arm;
        // a reset, re-enable, changed reference or new group cannot promote this attempt.
        if (eligible.length) {
          const eligibleGroups = new Set(eligible.map((r) => { const loc = parseSessionKey(r.key)!; return JSON.stringify([loc.harness, loc.sessionId]); }));
          const candidate: CommittedDiscovery = { v: 1, tenant: { ...input.tenant }, originId: input.originId, batchId: input.batchId,
            batchDigest: input.batchDigest, batchKey, claimToken: input.claimToken, fenceInstance: snapshot.fenceInstance,
            fenceVersion: snapshot.fenceVersion, resets: snapshot.resets,
            epochs: Object.fromEntries([...eligibleGroups].flatMap((g) => { const raw = allowed.get(g)!;
              if (raw === null) return [];
              const k = sessionKeyHash(raw[0], raw[1]); return [[k, snapshot.epochs[k]!]];
            })), canonical: { ...canonical },
            manifests: eligible, excludedRecordOrdinals: [...(snapshot.discoveryStale ?? [])],
            discoveredAtMs: snapshot.discovery?.candidate.discoveredAtMs ?? nowMs(), creation: { kind: "unknown" } };
          if (!count(candidate.discoveredAtMs) || candidate.discoveredAtMs > 8_640_000_000_000_000 || Buffer.byteLength(JSON.stringify(candidate)) > DISCOVERY_MAX_BYTES)
            throw new LedgerUnavailableError("ledger_discovery_input_refused");
          const intent: DiscoveryIntent = { digest: discoveryDigest(candidate), key: discoveryKey(keyRoot, candidate), candidate };
          const membership: DiscoveryMembership = { intentDigest: intent.digest,
            writtenRecordOrdinals: input.records.flatMap((r, i) => eligibleGroups.has(discoveryRecordGroup(r)) ? [ordinals[i]!] : []) };
          if (!validDiscoveryIntent(intent) || !validDiscoveryMembership(membership, intent, snapshot.discoveryStale, snapshot.discoveryRecordCount))
            throw new LedgerUnavailableError("ledger_discovery_input_refused");
          const changed = snapshot.discovery && (JSON.stringify(snapshot.discovery) !== JSON.stringify(intent)
            || JSON.stringify(snapshot.discoveryMembership) !== JSON.stringify(membership));
          if (changed) {
            const prior = snapshot.discovery!.candidate;
            const { manifests: _oldRefs, epochs: _oldEpochs, ...oldScope } = prior;
            const { manifests: _newRefs, epochs: _newEpochs, ...newScope } = candidate;
            const removed = prior.manifests.filter((r) => !eligible.some((n) => JSON.stringify(n) === JSON.stringify(r)));
            const deletedOnly = removed.length > 0 && membership.writtenRecordOrdinals.every((i) => snapshot.discoveryMembership!.writtenRecordOrdinals.includes(i))
              && eligible.every((r) => prior.manifests.some((n) => JSON.stringify(n) === JSON.stringify(r)))
              && removed.every(deletedReference);
            if (JSON.stringify(oldScope) !== JSON.stringify(newScope) || !deletedOnly)
              throw new LedgerUnavailableError("ledger_attempt_superseded");
          }
          if (!snapshot.discovery || changed) {
            if (!(await casPut(store, batchKey, { ...snapshot, discovery: intent, discoveryMembership: membership }, stored.version))) throw new LedgerUnavailableError("ledger_attempt_superseded");
            const updated = await readDoc(store, batchKey, validBatch, "ledger_batch_record_invalid");
            if (!updated || updated.doc.claimToken !== input.claimToken || updated.doc.discovery?.digest !== intent.digest
              || JSON.stringify(updated.doc.discoveryMembership) !== JSON.stringify(membership))
              throw new LedgerUnavailableError("ledger_attempt_superseded");
            stored = updated;
            snapshot = updated.doc;
          }
        } else if (snapshot.discovery) {
          if (!snapshot.discovery.candidate.manifests.every(deletedReference))
            throw new LedgerUnavailableError("ledger_attempt_superseded");
          // Every captured write has been deleted and rearmed above. Retire its hint
          // only in the final committed CAS, so a failed CAS keeps recovery evidence.
          // Live input that was originally stale must not reopen the canonical writer.
          const { discovery: _obsoleteIntent, discoveryMembership: _obsoleteMembership, ...retired } = snapshot;
          snapshot = retired;
        }
      } else if (snapshot.discovery || discoveryCanonical) {
        // Every opted-in commit requires server writer refs. This also refuses unqualified
        // staged/fan-out commits, whose empty revision list must not ACK without a hint.
        throw new LedgerUnavailableError("ledger_discovery_input_refused");
      }

      const groups = new Map<string, IndexEntryInput[]>();
      for (const r of input.records) {
        if (r.sessionId !== null && firstSet.has(pairId(r.source, r.sessionId))) continue;
        const key = keys.revisions(input.originId, r.recordId);
        const sk = r.sessionId === null ? null : sessionKeyHash(r.source, r.sessionId);
        const g = groups.get(key) ?? [];
        g.push({ recordId: r.recordId, revision: r.revision, revisionId: r.revisionId, digest: r.digest, sessionKey: sk,
          epoch: sk === null ? 0 : snapshot.epochs[sk]!, resets: sk === null ? 0 : snapshot.resets });
        groups.set(key, g);
      }
      await mapLimit([...groups], parallel, ([key, entries]) => mergeIndex(key, first.fence, input.originId, entries));
      // A fenced session the fence no longer deletes (re-enabled since the claim): SQL's invalidated.
      const fenced = first.fenced;
      if (fenced.some(([s, id]) => !first.deleted.has(pairId(s, id)))) throw new LedgerUnavailableError("ledger_attempt_superseded");
      // Create-only locator BEFORE the final commit CAS. A crash leaves an ineligible hint,
      // never an ACK without discovery; retry/new claim is bound to its own token and intent.
      if (snapshot.discovery) {
        const intent = snapshot.discovery;
        if (!(await casPut(store, intent.key, intent.candidate, undefined))) {
          const prior = await readDoc(store, intent.key, (v): v is CommittedDiscovery =>
            validDiscoveryIntent({ digest: intent.digest, key: intent.key, candidate: v }), "ledger_discovery_collision");
          if (!prior || JSON.stringify(prior.doc) !== JSON.stringify(intent.candidate)) throw new LedgerUnavailableError("ledger_discovery_collision");
        }
      }
      // 3. pending -> committed.
      if (!(await casPut(store, batchKey, { ...snapshot, state: "committed" }, stored.version))) {
        const now = await readDoc(store, batchKey, validBatch, "ledger_batch_record_invalid");
        if (!(now && now.doc.state === "committed" && now.doc.claimToken === input.claimToken && now.doc.digest === input.batchDigest
          && now.doc.discovery?.digest === snapshot.discovery?.digest
          && JSON.stringify(now.doc.discoveryMembership) === JSON.stringify(snapshot.discoveryMembership)))
          throw new LedgerUnavailableError("ledger_attempt_superseded");
      }
      return { rearmed: fenced.length };
    },

    // Decision 0005: no slot table. With a tenant limiter (self-host), an in-process cap per replica; without one
    // (the hosted Lambda), none: its reserved concurrency and SQS batch size bound it.
    async acquireSlot(request) { return opts.tenantLimiter ? opts.tenantLimiter.acquire(request) : { ok: true }; },
    async releaseSlot(tenant, holder) { opts.tenantLimiter?.release(tenant, holder); },

    async setSessionUploads(input: SelectionInput): Promise<void> {
      await applySelection(input);
    },
    async resetUploadedSessions(tenant: LedgerTenant, requestId: string): Promise<number> {
      return (await applyReset(tenant, requestId)).deleted;
    },
    async applyOrderedControl(input: OrderedControlInput): Promise<OrderedControlResult> {
      if (input.custody) throw new LedgerUnavailableError("ledger_s3_custody_unsupported");
      let control: OrderedControl;
      try { control = orderedControl(input.control); } catch { throw new LedgerUnavailableError("ledger_input_refused"); }
      if (control.kind === "selection") {
        if (!("originId" in input)) throw new LedgerUnavailableError("ledger_input_refused");
        const r = await applySelection(input, control);
        return { control: { ...control, outcome: r.outcome }, updated: r.updated };
      }
      if (!("requestId" in input)) throw new LedgerUnavailableError("ledger_input_refused");
      const r = await applyReset(input.tenant, input.requestId, control);
      return { control: { ...control, outcome: r.outcome }, deleted: r.deleted };
    },
  };
}

/** The Worker's S3 fence mirror (INGEST_S3_FENCE_MIRROR): unordered controls as s3Ledger's, ordered ones by SQL's verdict. */
export interface S3FenceMirror extends Pick<Ledger, "setSessionUploads" | "resetUploadedSessions"> {
  /**
   * Before SQL decides an ordered disable or reset: record it PENDING (fail closed for admission) and return this
   * request's hold (pass it to abortOrdered). An enable: nothing, undefined.
   */
  beginOrdered(input: OrderedControlInput): Promise<string | undefined>;
  /**
   * SQL refused the control definitely: release THIS request's hold only. The entry goes when no hold is left, so a
   * duplicate request that got it applied (and died before its finish) keeps it pending: fail closed.
   */
  abortOrdered(input: OrderedControlInput, hold: string | undefined): Promise<void>;
  /**
   * SQL's verdict. applied, replay and stale all land the effect: SQL answers stale only with a same-digest receipt,
   * so the control WAS applied (since superseded). Per-session order decides what still lands; pending removed.
   */
  finishOrdered(input: OrderedControlInput, outcome: "applied" | "replay" | "stale"): Promise<void>;
}

/**
 * The Worker's S3 fence mirror while SQL stays the Worker's ledger (decision 0005 "Controls"). For ORDERED controls
 * SQL is the ordering authority (gap, epoch, digest: ingest_apply_ordered_control), and S3 only ever follows SQL's
 * verdict, so S3 is never live where SQL is deleted:
 *
 *   disable / reset   beginOrdered (S3, pending: admission treats the sessions as deleted / refuses every claim)
 *                     -> SQL -> finishOrdered with SQL's outcome, or abortOrdered when SQL refused it definitely.
 *                     An ambiguous SQL failure leaves it pending (fail closed) until the retry's verdict.
 *   enable            SQL -> finishOrdered (a lift lands only for applied / replay).
 *
 * Finalisation keeps per-session order: a session's effect lands only if the control is newer (same epoch, higher
 * version; another epoch counts as newer) than the last one applied to that session, and an enable never lands
 * under a newer ordered reset. A reset only BEGINS here (resetBeginOnly: one CAS, the Worker's subrequest budget);
 * the next S3-ledger claim finishes it. Unordered controls are s3Ledger's (S3 first for a disable or reset).
 */
export function s3ControlMirror(store: ObjectStore, keyRoot: string, opts: Omit<S3LedgerOptions, "acceptanceMode" | "resetBeginOnly"> = {}): S3FenceMirror {
  const ledger = s3Ledger(store, keyRoot, { ...opts, acceptanceMode: "canonical", resetBeginOnly: true });
  const io = s3LedgerObjects(store, keyRoot, opts);
  const nowMs = opts.nowMs ?? Date.now;
  const parse = (input: OrderedControlInput) => {
    let control: OrderedControl;
    try { control = orderedControl(input.control); } catch { throw new LedgerUnavailableError("ledger_input_refused"); }
    if ("requestId" in input ? (control.kind !== "reset" || !mapKey(input.requestId))
      : (control.kind !== "selection" || !mapKey(input.originId) || !Array.isArray(input.sessions) || !input.sessions.every(pairOk) || typeof input.enabled !== "boolean"))
      throw new LedgerUnavailableError("ledger_input_refused");
    return { control, key: `${control.epoch}:${control.version}:${control.digest}`, fenceKey: io.keysFor(input.tenant).fence };
  };
  /** Two ordered controls' order: by version within one epoch; across epochs it is not known (`unknown`). */
  const compare = (a: [string, string], b: [string, string]): "newer" | "same" | "older" | "unknown" =>
    a[0] !== b[0] ? "unknown" : BigInt(a[1]) > BigInt(b[1]) ? "newer" : BigInt(a[1]) === BigInt(b[1]) ? "same" : "older";
  const sameCtl = (a: [string, string], b: [string, string] | undefined) => b !== undefined && a[0] === b[0] && a[1] === b[1];
  const newHold = opts.newToken ?? randomUUID;
  return {
    setSessionUploads: (input) => ledger.setSessionUploads(input),
    resetUploadedSessions: (tenant, requestId) => ledger.resetUploadedSessions(tenant, requestId),
    async beginOrdered(input) {
      const { key, fenceKey } = parse(input);
      if (!("requestId" in input) && input.enabled) return undefined;
      const hold = newHold();
      const entry: PendingControl = "requestId" in input ? { kind: "reset", requestId: input.requestId } : { kind: "selection", originId: input.originId, sessions: input.sessions.map(([a, b]) => [a, b]) };
      await io.editFence(fenceKey, (f) => {
        const pending = (f.pending ??= {});
        const cur = Object.hasOwn(pending, key) ? pending[key]! : (pending[key] = { ...entry, holders: [] });
        const holders = (cur.holders ??= []);
        if (holders.length < MAX_HOLDERS) holders.push(hold); // full: this request holds nothing (it cannot release it)
        return { next: f, result: undefined };
      });
      return hold;
    },
    async abortOrdered(input, hold) {
      const { key, fenceKey } = parse(input);
      if (!("requestId" in input) && input.enabled) return;
      if (hold === undefined) return;
      await io.editFence(fenceKey, (f) => {
        const cur = f.pending && Object.hasOwn(f.pending, key) ? f.pending[key]! : undefined;
        const i = cur?.holders?.indexOf(hold) ?? -1;
        if (!cur || i < 0) return { next: null, result: undefined };
        cur.holders!.splice(i, 1);
        if (cur.holders!.length === 0) delete f.pending![key];
        return { next: f, result: undefined };
      });
    },
    async finishOrdered(input, outcome) {
      const { control, key, fenceKey } = parse(input);
      const at: [string, string] = [control.epoch, control.version];
      const atMs = nowMs();
      await io.editFence(fenceKey, (f) => {
        let changed = false;
        if (f.pending && Object.hasOwn(f.pending, key)) { delete f.pending[key]; changed = true; }
        // applied, replay and stale alike: SQL applied this control (stale = applied earlier, since superseded).
        void outcome;
        const order = (f.controlOrder ??= {});
        if ("requestId" in input) {
          if (!Object.hasOwn(f.resetRequests, input.requestId)) { applyFenceChange(f, { reset: { requestId: input.requestId, atMs, result: null } }); changed = true; }
          if (order.reset === undefined || compare(at, order.reset) !== "older") { if (!sameCtl(at, order.reset)) { order.reset = at; changed = true; } }
          return { next: changed ? f : null, result: undefined };
        }
        const sessions = (order.sessions ??= {});
        const perOrigin = Object.hasOwn(sessions, input.originId) ? sessions[input.originId]! : (sessions[input.originId] = {});
        const land: [string, string][] = [];
        for (const [src, id] of input.sessions) {
          const k = sessionKeyHash(src, id);
          const cur = own(perOrigin, k);
          const vs = cur === undefined ? "newer" : compare(at, cur);
          // A replay, or a newer control already landed for the session: nothing.
          if (vs === "older" || vs === "same") continue;
          // Across an epoch rotation the order is unknown: fail closed (a disable lands, an enable does not).
          if (vs === "unknown" && input.enabled) continue;
          // An enable never lifts under a reset at or after it (or of an unknown order).
          if (input.enabled && order.reset && compare(at, order.reset) !== "newer") { perOrigin[k] = at; changed = true; continue; }
          perOrigin[k] = at;
          land.push([src, id]);
          changed = true;
        }
        if (land.length) {
          if (input.enabled) {
            const lift = new Set(land.map(([a, b]) => pairId(a, b)));
            const after = (own(f.deleted, input.originId) ?? []).filter(([a, b]) => !lift.has(pairId(a, b)));
            if (after.length) f.deleted[input.originId] = after; else delete f.deleted[input.originId];
          } else applyFenceChange(f, { deletions: [{ originId: input.originId, sessions: land }] });
        }
        return { next: changed ? f : null, result: undefined };
      });
    },
  };
}

/**
 * Self-host with INGEST_LEDGER=s3, until the read side moves (decision 0005 "Read side"): the read API and the
 * eraser still read SQL `upload_deletions`, so every control writes the S3 fence FIRST (the authority) and then
 * RECONCILES SQL to the fence: each session the control touched is disabled in SQL if the fence deletes it and
 * enabled if not. After the SQL writes the fence is read again; if it moved (another control landed), SQL is
 * reconciled again, up to `rounds` times, else the control fails (`ledger_control_mirror_unstable`; its retry is
 * idempotent). A failure of either side fails the control. This is transitional deletion state for readers, not
 * upload accounting: claims and commits never touch SQL.
 *
 *   selection          S3, then SQL for its sessions per the fence.
 *   reset              S3, then SQL resetUploadedSessions (its request record, which the read side's reset
 *                      gates read), then the reconcile over every session the fence deletes AND every session
 *                      with an owner stub. SQL's own reset tombstones everything SQL owns, including a session
 *                      S3 keeps live (disabled then re-enabled with no upload since: its stub is an older epoch,
 *                      so the S3 reset does not own it); the reconcile lifts those again, so SQL ends with exactly
 *                      the fence's deletions. Sessions only SQL owned are covered by the ownership backfill, a
 *                      precondition of the fence-authority marker (the ingest role cannot read SQL ownership
 *                      without a migration).
 *   ordered controls   S3's applyOrderedControl, then the same reconcile (even when S3 judged it stale: S3 decides);
 *                      a stale reset writes no SQL reset record.
 */
export function withSqlControlMirror(s3: Ledger, sql: Pick<Ledger, "setSessionUploads" | "resetUploadedSessions">, store: ObjectStore, keyRoot: string, opts: { rounds?: number } = {}): Ledger {
  const io = s3LedgerObjects(store, keyRoot);
  const rounds = opts.rounds ?? 4;
  const same = (a: FenceRead, b: FenceRead) => a.state === "absent" ? b.state === "absent"
    : b.state === "present" && a.fence.instance === b.fence.instance && a.fence.version === b.fence.version;
  async function reconcile(tenant: LedgerTenant, sessions: { originId: string; pair: [string, string] }[], everyDeleted: boolean): Promise<void> {
    const key = io.keysFor(tenant).fence;
    const touched = new Map(sessions.map((t) => [JSON.stringify([t.originId, ...t.pair]), t]));
    let read = await io.readFence(key);
    for (let round = 0; round < rounds; round++) {
      const f = admissionView(read);
      if (everyDeleted) for (const [originId, pairs] of Object.entries(f.deleted)) for (const pair of pairs) touched.set(JSON.stringify([originId, ...pair]), { originId, pair });
      const groups = new Map<string, { originId: string; enabled: boolean; sessions: [string, string][] }>();
      for (const { originId, pair } of touched.values()) {
        const enabled = !isDeleted(f, originId, pair[0], pair[1]);
        const g = groups.get(JSON.stringify([originId, enabled])) ?? { originId, enabled, sessions: [] };
        g.sessions.push(pair);
        groups.set(JSON.stringify([originId, enabled]), g);
      }
      for (const g of groups.values())
        for (let i = 0; i < g.sessions.length; i += 2048) await sql.setSessionUploads({ tenant, originId: g.originId, sessions: g.sessions.slice(i, i + 2048), enabled: g.enabled });
      const again = await io.readFence(key);
      if (same(read, again)) return;
      read = again;
    }
    throw new LedgerUnavailableError("ledger_control_mirror_unstable");
  }
  const of = (originId: string, sessions: [string, string][]) => sessions.map((pair) => ({ originId, pair }));
  /** After SQL's reset: every session S3 knows (owner stubs) and every one it deletes, set in SQL as the fence says. */
  const reconcileAfterReset = async (tenant: LedgerTenant) => {
    const owners = await io.listOwners(io.keysFor(tenant));
    await reconcile(tenant, owners.map((d) => ({ originId: d.originId, pair: [d.source, d.sessionId] as [string, string] })), true);
  };
  return {
    ...s3,
    async setSessionUploads(input) {
      await s3.setSessionUploads(input);
      await reconcile(input.tenant, of(input.originId, input.sessions), false);
    },
    async resetUploadedSessions(tenant, requestId) {
      const n = await s3.resetUploadedSessions(tenant, requestId);
      await sql.resetUploadedSessions(tenant, requestId);
      await reconcileAfterReset(tenant);
      return n;
    },
    async applyOrderedControl(input) {
      const r = await s3.applyOrderedControl!(input);
      if ("requestId" in input) {
        // SQL's request record only for a reset S3 applied (or replays): a stale one never resets in SQL.
        if (r.control.outcome !== "stale") await sql.resetUploadedSessions(input.tenant, input.requestId);
        await reconcileAfterReset(input.tenant);
      } else await reconcile(input.tenant, of(input.originId, input.sessions), false);
      return r;
    },
  };
}
