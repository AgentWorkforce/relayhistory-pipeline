/**
 * The one-off buffered backlog drain (docs/decisions/0005-s3-native-upload-ledger.md, "The buffered
 * backlog"). Since the buffered cutover every upload was staged under
 * `<keyRoot>/<org>/buffered-batches/v1/…staged.ndjson.zst`, and the publisher that would move it into
 * the canonical layout never ran. This works through those objects from S3 alone: no SQL, no outbox.
 * It runs AFTER 0005's one-time fence backfill (step 0) and refuses any user not yet backfilled.
 *
 * Per staged object, in key order, with bounded concurrency:
 *
 *   0. 0005 step 0b: write ONLY stages SQL would publish, and only the lines it keeps: the sidecar (v2) carries SQL's
 *      own verdict (accepted-stage-export.ts): not live is `stage_not_live`; lines SQL does not keep are dropped
 *      (`not_kept`); and the user's S3 fence must be exactly as the export saw it (same instance, resets,
 *      resetsCompleted, kept-session epochs), else `fence_moved_since_export` (re-export first). The clock-based
 *      reset margin below stays as an extra guard. Write ONLY stages SQL acknowledged. Without the org's accepted-stage completion object
 *      every stage of it is `stage_export_missing`; a stage without its `<staged key>.accepted.json` sidecar
 *      is `stage_unacknowledged` (e.g. the consent gate refused it after the PUT, before the ACK); a sidecar
 *      whose sha256 is not the object's is `accepted_mismatch`. None of them is read further or written.
 *   0b. --execute writes nothing of an org without a valid fence-authority marker, by admission's own rule
 *      (ledger-s3 requireFenceAuthority: per-org marker, else the deployment-wide one): `fence_authority_missing`
 *      or `fence_authority_invalid`; while the deployment-wide stop (`.ledger/fence-authority/.stop.json`) is present,
 *      valid or not, nothing of any org: `fence_authority_stopped`. The dry run classifies anyway and counts
 *      `orgs_without_authority`.
 *   1. Skip it when its create-only `drained` marker (`<staged key>.drained.json`) exists.
 *   2. Read it (bounded), refuse a buffered-GC redaction barrier, check that the key names exactly this
 *      header and these bytes (org, workspace, machine, batch digest, claim token, sha256 of the stored
 *      frame), and validate every line and its ledger meta.
 *   3. Read the user's fence (`upload-fences.json`) and privacy journal (`privacy-journal.json`).
 *      - As admission: a PENDING ordered reset (`hasPendingReset`) is `control_pending`, skipped; a pending ordered
 *        disable's sessions count as deleted (`isDeletedForAdmission`). Fences may be v1 or v2 (v2 while pending).
 *      - Fence absent: `fence_absent`, skipped (not backfilled; it could republish a deleted session).
 *        Fence unreadable: `fence_unreadable`, skipped. Deleted (origin, source, session) lines drop.
 *      - Journal unreadable: skipped. A control pending or unresolved (`ambiguous`) in the journal:
 *        `privacy_control_open`, skipped, as the async consumer waits rather than guess.
 *      - Superseded by a later reset: the fence holds a reset COUNT (`resets`) and the journal a
 *        `seq` watermark with no times; a buffered staged header holds `received_at` but no journal
 *        witness (only async inbox objects carry one). So supersession uses the fence's
 *        `lastResetAtMs` (ledger-s3; the backfill sets it from SQL's reset times). `resets > 0` with
 *        `lastResetAtMs` 0: `reset_undeterminable`, skipped. A reset begun but not finished
 *        (`resetsCompleted < resets`): `reset_in_flight`, skipped (a claim finishes it; rerun after). With it, and a clock-skew margin M
 *        (default 5 minutes, floor 1 minute; `received_at` is the Worker's clock, `lastResetAtMs`
 *        the database's): `received_at <= lastResetAtMs - M` is `pre_reset`, dropped and marked;
 *        within M on either side of the reset is `reset_margin`, skipped and left undrained (never
 *        written, never marked); only `received_at >= lastResetAtMs + M` drains.
 *   4. Read the per-origin revision index shards (ledger-s3, per (origin, record id)). As the claim
 *      does, an entry the fence has forgotten (`entryForgotten`: a disable or reset since) counts as
 *      absent. Then an equal or higher stored revision is skipped, counted as `stale` (lower),
 *      `already_stored` (equal, same digest) or `revision_conflict` (equal, another digest: never
 *      written, since the reader fold refuses it, relayhistory-transform.ts chooseRelayhistoryRevision).
 *      An equal revision with the same digest is NOT taken as stored on the index's word: the FULL's revisions section
 *      indexes every owned lazy slot with its digest, and for a buffered org those lines exist only in this backlog.
 *      The session's canonical manifest is read (drain-materialization.ts readCanonicalSession, fail closed:
 *      `canonical_unreadable`); the line is `already_stored` only when the canonical session holds that exact line,
 *      else it is written (`materialized`) and its index entry stays as it is. drain-materialization.ts
 *      verifyDrainMaterialization proves the result record by record.
 *   4b. Register the ownership stubs of the sessions to be written (ledger-s3 `registerOwner`) BEFORE any
 *      canonical write, as the claim does, then re-read the fence: if it moved, `fence_moved` (rerun).
 *   5. Write the surviving groups through the writer (`writeGroups` with the staged batch digest and
 *      received_at, lines refitted with `fitLine`), as the staged fan-out would. The fan-out itself
 *      refuses buffered objects on purpose (`buffered_publication_refused`); this is the drain's own
 *      entry and does not touch that check. Idempotent under manifest CAS: a replay of the same batch
 *      digest appends nothing.
 *   6. As ledger-s3's commit: re-read the fence and journal; a deletion, epoch bump or reset that reached
 *      a written session, or any journal `seq` move, writes a create-only re-arm marker for the eraser
 *      (`writeRearm`) BEFORE any index merge.
 *   7. Merge the other written revisions with `mergeIndex`, stamped with step 3's generation (max wins,
 *      equal keeps the stored digest, forgotten entries dropped). Every session dropped as deleted in step 3 is re-armed too: an earlier
 *      partial run of this batch may have written it before the deletion.
 *   8. Write the create-only drained marker. Only now is the object done; any failure before this
 *      leaves it for a rerun, which is safe because every step above is idempotent.
 *
 * Fence, index and re-arm access goes through ledger-s3.ts `s3LedgerObjects` (`s3DrainLedger` adapts it
 * behind `DrainLedger`, which tests override), so the drain reads and writes exactly the formats and
 * semantics of the upload consumer and the control mirror. Only the privacy journal is read here.
 *
 * Within one process, batches touching the same (tenant, origin, session) index are serialised, so the
 * index check and the write cannot race each other. Across processes, an execute run holds a
 * create-only lease at `<keyRoot>/.drain/lock.json` (holder + expiry, CAS-renewed) and every run refuses
 * to start while an unexpired lease exists: ONE drain process at a time.
 *
 * Nothing here logs, and the summary holds counts only: never a key, tenant id or content.
 */
import { createHash, randomUUID } from "node:crypto";
import { isObjectStoreError, objectKey, STORE_TRANSPORT_CAUSES, storeTransportCause, type ObjectStore, type ObjectStoreError, type ObjectVersion } from "../shared/vendor.ts";
import { layoutComponent } from "../shared/layout-component.ts";
import { journalKey } from "./async-admission.ts";
import { LedgerUnavailableError, type LedgerTenant } from "./ledger.ts";
import {
  entryForgotten, fenceAuthorityKey, fenceAuthorityStopKey, fenceEpoch, hasPendingReset, isDeletedForAdmission, newFence, orgFenceAuthorityKey, recordGeneration, s3LedgerObjects,
  sessionKeyHash, validFenceAuthority, validOrgFenceAuthority, type FenceDoc, type FenceRead, type IndexEntry, type IndexEntryInput,
} from "./ledger-s3.ts";
import { fitLine } from "./oversize.ts";
import { CanonicalReadError, canonicalHolds, readCanonicalSession, type CanonicalLine } from "./drain-materialization.ts";
import { routedRawChunkSealerDeps } from "../../packages/pipeline/src/lib/scrub-engine/index.ts";
import { BUFFER_STAGE_MAX_BYTES, decodeStaged, type StagedHeader } from "./staging.ts";
import { ObjectTooLargeError, REQUEST_TIMEOUT_MS, TRANSIENT_ATTEMPTS, boundedRead, retryTransient, timedReads } from "./transient-reads.ts";
import {
  IngestWriteError,
  NO_SESSION_HARNESS,
  NO_SESSION_ID,
  liveMachineId,
  writeGroups,
  type Group,
  type LineMeta,
  type WriteTarget,
} from "./writer.ts";

export const DRAINED_SUFFIX = ".drained.json";
/** Written into every `drained` marker since materialization (step 4): a marker without it may hide unwritten lines. */
export const MATERIALIZATION_VERSION = 1;
/**
 * 0005 step 0b: the accepted-stage export (accepted-stage-export.ts) writes one create-only sidecar per stage
 * whose receipt SQL acknowledged, and one completion object per org once that org's export is whole. The drain
 * writes ONLY stages with a sidecar naming their exact bytes, and none of an org without a completion object.
 */
export const ACCEPTED_SUFFIX = ".accepted.json";
/** The most the drain reads of an accepted sidecar (1 MiB). */
const ACCEPTED_MAX_BYTES = 1024 * 1024;
/**
 * Create-only `<stage key>.superseded.json` (accepted-stage-export.ts): the stage left SQL's candidate set after an
 * earlier export wrote its sidecar. The drain never writes a superseded stage (`stage_superseded`), whatever its sidecar.
 */
export const SUPERSEDED_SUFFIX = ".superseded.json";
export interface SupersededRecord { v: 1; kind: "buffered-superseded"; stage_sha256: string }
export const acceptedCompleteKey = (keyRoot: string, orgId: string) => `${keyRoot}/.drain/accepted-stages/v1/${orgId}.complete.json`;
/**
 * A resumable drain checkpoint (lander P2-A on #585): the low watermark AND the accepted-stage export generation
 * (`completedAtMs` of each org's completion object, or null without one) of every org at or before it. Outcomes like
 * `stage_not_live` are final only within one export generation: a re-export can replace a sidecar's verdict by CAS, so
 * a checkpoint taken under another generation is never trusted (the run restarts from the beginning instead).
 */
export interface DrainCheckpoint { v: 1; key: string; exports: Record<string, number | null> }
const stripSidecar = (key: string) => key.replace(/\.(drained|accepted|superseded)\.json$/, "");
export function parseDrainCheckpoint(text: string): DrainCheckpoint | null {
  try {
    const v = JSON.parse(text) as Record<string, unknown>;
    if (!isObject(v) || v.v !== 1 || typeof v.key !== "string" || parseStagedKey(stripSidecar(v.key)) === null || !isObject(v.exports)) return null;
    for (const [org, g] of Object.entries(v.exports)) {
      if (org === "__proto__" || !(g === null || (Number.isSafeInteger(g) && (g as number) > 0))) return null;
    }
    return { v: 1, key: v.key, exports: { ...(v.exports as Record<string, number | null>) } };
  } catch {
    return null;
  }
}
/**
 * The export's verdict for one stage (v2, accepted-stage-export.ts): SQL's own liveness test, the lines SQL keeps
 * (per object group, the kept line indexes), and the user's S3 fence as the export saw it.
 */
export interface AcceptedMarker {
  v: 2;
  kind: "buffered-accepted";
  stage_sha256: string;
  live: boolean;
  kept: number[][];
  fence: { instance: string; resets: number; resetsCompleted: number; epochs: Record<string, number> } | null;
}
export interface AcceptedComplete { v: 1; kind: "buffered-accepted-complete"; stages: number; completedAtMs: number }
export function parseAcceptedMarker(text: string): AcceptedMarker | null {
  try {
    const v = JSON.parse(text) as Record<string, unknown>;
    if (!isObject(v) || v.v !== 2 || v.kind !== "buffered-accepted" || typeof v.stage_sha256 !== "string" || !HEX64.test(v.stage_sha256) ||
        typeof v.live !== "boolean" || !Array.isArray(v.kept) || Object.keys(v).length !== 6) return null;
    for (const g of v.kept as unknown[]) {
      if (!Array.isArray(g)) return null;
      let prev = -1;
      for (const j of g) {
        if (!Number.isInteger(j) || (j as number) <= prev) return null;
        prev = j as number;
      }
    }
    const f = v.fence;
    if (f !== null) {
      if (!isObject(f) || typeof f.instance !== "string" || !Number.isSafeInteger(f.resets) || !Number.isSafeInteger(f.resetsCompleted) || !isObject(f.epochs) ||
          !Object.values(f.epochs).every((n) => Number.isSafeInteger(n) && (n as number) >= 0)) return null;
    }
    return v as unknown as AcceptedMarker;
  } catch {
    return null;
  }
}
export function parseAcceptedComplete(text: string): AcceptedComplete | null {
  try {
    const v = JSON.parse(text) as Record<string, unknown>;
    return isObject(v) && v.v === 1 && v.kind === "buffered-accepted-complete" && Number.isSafeInteger(v.stages) && (v.stages as number) >= 0 &&
      Number.isSafeInteger(v.completedAtMs) && (v.completedAtMs as number) > 0 ? (v as unknown as AcceptedComplete) : null;
  } catch {
    return null;
  }
}
/** Clock-skew margin around a user's last reset (see step 3): default and floor. */
export const RESET_MARGIN_DEFAULT_MS = 5 * 60_000;
export const RESET_MARGIN_MIN_MS = 60_000;
export const STAGED_SUFFIX = ".staged.ndjson.zst";
export const MAX_DRAIN_CONCURRENCY = 32;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });
const sha256Hex = (value: string | Uint8Array) => createHash("sha256").update(value).digest("hex");
const HEX64 = /^[0-9a-f]{64}$/;
const isObject = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);
const ident = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v.length <= 512 && !/[\x00-\x1f\x7f]/.test(v);

/** `<root>/<org>/buffered-batches/v1/ws=<ws>/m=srv_<32>/b=<batch32>-<content16>-<claim32>.staged.ndjson.zst` */
const STAGED_KEY =
  /^([a-z0-9][a-z0-9-]{0,62})\/((?!\.)[A-Za-z0-9._-]{1,128})\/buffered-batches\/v1\/ws=((?!\.)[A-Za-z0-9._-]{1,128})\/m=(srv_[0-9a-f]{32})\/b=([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{32})\.staged\.ndjson\.zst$/;

export interface StagedKeyParts {
  keyRoot: string;
  orgId: string;
  workspace: string;
  machine: string;
  batch32: string;
  content16: string;
  claim32: string;
}

export function parseStagedKey(key: string): StagedKeyParts | null {
  const m = STAGED_KEY.exec(key);
  if (!m || key.split("/").some((s) => s === "." || s === "..")) return null;
  return { keyRoot: m[1]!, orgId: m[2]!, workspace: m[3]!, machine: m[4]!, batch32: m[5]!, content16: m[6]!, claim32: m[7]! };
}

// ---- the S3 upload ledger's objects (ledger-s3.ts, #580) ----

/** What the drain reads from the v3 privacy journal (async-admission.ts). */
export interface JournalState {
  seq: number;
  /** Controls begun and not yet settled. */
  pending: number;
  /** Controls a consumer completed conservatively; unresolved until their next attempt. */
  ambiguous: number;
}

/**
 * The drain's ledger: ledger-s3.ts `s3LedgerObjects` itself (keys, fence read, revision shards, ownership stubs,
 * re-arm markers; the SAME formats and rules as admission), plus the privacy journal reader. Tests override
 * single methods. Every method fails closed (throws) on an unreadable object.
 */
export type DrainLedger = Pick<ReturnType<typeof s3LedgerObjects>, "keysFor" | "readFence" | "readIndex" | "mergeIndex" | "registerOwner" | "writeRearm"> & {
  /** null when the user has no journal (no ordered control ever ran). */
  readJournal(tenant: LedgerTenant): Promise<JournalState | null>;
};

export class DrainLedgerError extends Error {
  constructor(readonly code: "journal_invalid") {
    super(`buffered drain ledger: ${code}`);
    this.name = "DrainLedgerError";
  }
}

/** The v3 journal shape (async-admission.ts validJournal); anything else fails closed. */
export function parseJournal(text: string): JournalState {
  let v: unknown;
  try {
    v = JSON.parse(text);
  } catch {
    throw new DrainLedgerError("journal_invalid");
  }
  if (!isObject(v) || v.v !== 3 || !Number.isSafeInteger(v.seq) || (v.seq as number) < 0 || !Array.isArray(v.pending) || !Array.isArray(v.ambiguous) ||
      !(v.pending as unknown[]).every((p) => isObject(p) && typeof p.id === "string" && Number.isSafeInteger(p.startMs)) ||
      !(v.ambiguous as unknown[]).every((a) => typeof a === "string")) throw new DrainLedgerError("journal_invalid");
  return { seq: v.seq as number, pending: v.pending.length, ambiguous: v.ambiguous.length };
}

async function readText(store: ObjectStore, key: string, max = 8 * 1024 * 1024): Promise<{ text: string; version: ObjectVersion } | null> {
  let object;
  try {
    object = await store.getObject(objectKey(key));
  } catch (error) {
    if (isObjectStoreError(error, "not_found")) return null;
    throw error;
  }
  const bytes = await boundedRead(object.body, max);
  return { text: decoder.decode(bytes), version: object.meta.version };
}

export function s3DrainLedger(store: ObjectStore, keyRoot: string, opts: { sleep?: (ms: number) => Promise<void>; random?: () => number; nowMs?: () => number } = {}): DrainLedger {
  const io = s3LedgerObjects(store, keyRoot, opts);
  return {
    keysFor: io.keysFor, readFence: io.readFence, readIndex: io.readIndex, mergeIndex: io.mergeIndex, registerOwner: io.registerOwner, writeRearm: io.writeRearm,
    async readJournal(tenant) {
      const got = await readText(store, journalKey(keyRoot, tenant));
      return got ? parseJournal(got.text) : null;
    },
  };
}

/** A store that refuses every mutation: the dry run's defence in depth. */
export function readOnlyStore(store: ObjectStore): ObjectStore {
  return new Proxy(store, {
    get(target, prop) {
      if (prop === "put" || prop === "delete") return async () => { throw new Error("drain_dry_run_write_refused"); };
      const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
      return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
    },
  });
}

/** A store whose `put` and `delete` refuse (DrainLockError) whenever `ok()` is false: the lease fence on every write. */
export function leaseGuardedStore(store: ObjectStore, ok: () => boolean): ObjectStore {
  return new Proxy(store, {
    get(target, prop) {
      const value = (target as unknown as Record<PropertyKey, unknown>)[prop];
      if (prop === "put" || prop === "delete") return async (...args: unknown[]) => {
        if (!ok()) throw new DrainLockError("drain_lock_lost");
        return (value as (...a: unknown[]) => unknown).apply(target, args);
      };
      return typeof value === "function" ? (value as (...a: unknown[]) => unknown).bind(target) : value;
    },
  });
}

// ---- classification ----

export type ObjectOutcome =
  | "drained"
  | "would_drain"
  | "already_drained"
  | "pre_reset"
  | "redacted"
  | "vanished"
  | "corrupt"
  | "key_mismatch"
  | "ambiguous_replacement"
  | "fence_absent"
  | "fence_unreadable"
  | "journal_unreadable"
  | "privacy_control_open"
  | "reset_undeterminable"
  | "reset_margin"
  | "reset_in_flight"
  | "control_pending"
  | "fence_authority_missing"
  | "fence_authority_invalid"
  | "fence_authority_stopped"
  | "user_hold"
  | "user_stopped"
  | "hold_failed"
  | "lock_lost"
  | "index_unreadable"
  | "canonical_unreadable"
  | "materialization_unverified"
  | "marker_foreign"
  | "write_failed"
  | "index_merge_failed"
  | "fence_recheck_failed"
  | "fence_moved"
  | "stage_unacknowledged"
  | "stage_export_missing"
  | "accepted_mismatch"
  | "stage_not_live"
  | "stage_superseded"
  | "fence_moved_since_export"
  | "marker_failed"
  | "internal_error";

const OUTCOMES: ObjectOutcome[] = [
  "drained", "would_drain", "already_drained", "pre_reset", "redacted", "vanished", "corrupt", "key_mismatch",
  "ambiguous_replacement", "fence_absent", "fence_unreadable", "journal_unreadable", "privacy_control_open", "reset_undeterminable", "reset_margin", "reset_in_flight", "control_pending", "fence_authority_missing", "fence_authority_invalid", "fence_authority_stopped", "user_hold", "user_stopped", "hold_failed", "lock_lost", "index_unreadable", "canonical_unreadable", "materialization_unverified", "marker_foreign", "write_failed",
  "index_merge_failed", "fence_recheck_failed", "fence_moved", "stage_unacknowledged", "stage_export_missing", "accepted_mismatch", "stage_not_live", "stage_superseded", "fence_moved_since_export", "marker_failed", "internal_error",
];

/**
 * Outcomes that end an object for good: marked (`drained`, `already_drained`, `pre_reset`), or a staged object no rerun
 * can ever drain (`redacted`, `vanished`, `corrupt`, `key_mismatch`, and an `ambiguous_replacement` whose peers all
 * read cleanly). Every other outcome is left for a rerun: the checkpoint never passes it, and a hold entry is never
 * released for it.
 */
export const TERMINAL_OUTCOMES: ReadonlySet<ObjectOutcome> = new Set<ObjectOutcome>([
  "drained", "already_drained", "pre_reset", "redacted", "vanished", "corrupt", "key_mismatch", "ambiguous_replacement",
  // The stage's create-only marker holds another outcome (an erase's, another digest): final, never this run's.
  "marker_foreign",
  // 0005 step 0b: SQL never acknowledged it, or its verdict refuses it. Final only within one export generation: a
  // re-export can write or replace a sidecar (by CAS) with another verdict, so a checkpoint records each org's generation
  // and is not trusted under another (DrainCheckpoint). (`stage_export_missing` and `fence_moved_since_export` are left
  // for a rerun after a fresh export.)
  "stage_unacknowledged", "accepted_mismatch", "stage_not_live", "stage_superseded",
]);
/** A staged object in one of these states can never drain: a hold entry naming it holds nothing (pruned). */
const UNDRAINABLE_READS: ReadonlySet<Read["kind"]> = new Set<Read["kind"]>(["redacted", "vanished", "corrupt", "key_mismatch"]);

export interface DrainSummary {
  mode: "dry_run" | "execute";
  orgs: number;
  /** Staged objects listed (after start-after). */
  listed: number;
  /** Listed keys that are neither a staged object nor a drained marker. */
  foreign_keys: number;
  objects: Record<ObjectOutcome, number>;
  lines: {
    /** Lines in drainable batches (after the reset check). */
    candidate: number;
    /** Written (execute) or would be written (dry run). */
    written: number;
    fenced: number;
    stale: number;
    /**
     * Index-equal lines whose canonical session already holds the exact record (truly stored). An index entry alone
     * is never taken as canonical bytes: the FULL seeds owned lazy slots with their digest (drain-materialization.ts).
     */
    already_stored: number;
    /** Index-equal lines the canonical layout did not hold: written (counted in `written` too). */
    materialized: number;
    revision_conflict: number;
    /** Lines SQL does not keep (the export's verdict: GC-dropped, not body-accepted, or not live). */
    not_kept: number;
  };
  /** `rematerialize` only: stages with a pre-materialization `drained` marker drained again. */
  rematerialize_revisited: number;
  /** Session groups written (execute) or that would be (dry run). */
  sessions_written: number;
  rearmed: number;
  /**
   * Hold writes that failed: an intent before a write (the batch is refused, `hold_failed`), a release after its
   * index merge (left unmarked, `hold_failed`), or the best-effort re-record after a partial write.
   */
  hold_failures: number;
  /** Hold entries removed because their batch was already marked or can never drain (execute only). */
  holds_pruned: number;
  /** Orgs without a valid fence-authority marker (per-org, else deployment-wide): --execute writes nothing of them. */
  orgs_without_authority: number;
  /** Dry run with assumeEmptyFence: batches whose user had no fence, classified as if it were empty. */
  fence_assumed_empty: number;
  /** Write failures by closed code (IngestWriteError code, or `storage`). */
  write_failures: Record<string, number>;
  stopped: "complete" | "max_objects";
  /** Present only when the run's lease release failed (DRAIN_LEASE_RELEASE_FAILED): it runs out its TTL. */
  lease_release?: typeof DRAIN_LEASE_RELEASE_FAILED;
  /**
   * How a `resume` checkpoint was used: `none` (none given), `resumed`, or `reset_export_changed`. In that last case an
   * org at or before the checkpoint has a different accepted-stage export generation now (a re-export can flip a stage's
   * verdict), so the run starts from the beginning: drained objects are skipped by their markers.
   */
  resume: "none" | "resumed" | "reset_export_changed";
  /**
   * Present only when some object was `internal_error`: each one counted by `<site>__<code>` (internalErrorCode), the
   * site being where it was raised (`read` the staged object, `hold_release` before an ambiguous replacement ends,
   * `accepted_read` the export's sidecar and its verdict, `drain` the object's drain). Every key is a lowercase
   * identifier of at most 64 characters, as backlog-ops' counts-only receipt requires (countsOnly). At most
   * INTERNAL_ERROR_CAUSES_MAX distinct entries; a further new one is counted under `overflow`. Closed codes only: never
   * an error message, class name, key, path or tenant id.
   */
  internal_error_causes?: Record<string, number>;
}

/** Where an `internal_error` was raised (DrainSummary.internal_error_causes). */
export type InternalErrorSite = "read" | "hold_release" | "accepted_read" | "drain";
/** Distinct `<site>__<code>` entries kept in internal_error_causes before new ones fold into `overflow`. */
export const INTERNAL_ERROR_CAUSES_MAX = 16;
/** Every cause the closed rules below do not name (internalErrorCode). */
export const INTERNAL_ERROR_OTHER = "other_error";
/** backlog-ops' receipt key (countsOnly): the shape every internal_error_causes key keeps. */
const RECEIPT_KEY = /^[a-z][a-z0-9_]{0,63}$/u;
const STORE_CODES: ReadonlySet<string> = new Set(Object.keys({
  not_found: 0, already_exists: 0, precondition_failed: 0, content_mismatch: 0, invalid_key: 0, invalid_argument: 0, unsupported: 0,
  unauthorized: 0, transient: 0, backend: 0,
} satisfies Record<ObjectStoreError["code"], 0>));
const TRANSPORT_CAUSES: ReadonlySet<string> = new Set<string>(STORE_TRANSPORT_CAUSES);
/** The closed codes of the pipeline's own errors a drain step can throw, each reported as itself. */
const PIPELINE_CODES: ReadonlySet<string> = new Set(Object.keys({
  drain_locked: 0, drain_peer_locked: 0, drain_lock_invalid: 0, drain_lock_lost: 0, journal_invalid: 0,
  tenant_not_a_segment: 0, foreign_manifest: 0, manifest_identity_mismatch: 0, manifest_contended: 0, pointer_invalid: 0,
  manifest_invalid: 0, chunk_missing: 0, chunk_digest_mismatch: 0, chunk_invalid: 0,
} satisfies Record<DrainLockError["code"] | DrainLedgerError["code"] | IngestWriteError["code"] | CanonicalReadError["code"], 0>));
/**
 * PostgreSQL's SQLSTATE classes (the first two characters; appendix A), plus this repository's RH class
 * (ORG_ADMISSION_HELD_SQLSTATE): a Postgres error is reported by its class only, so the labels stay a fixed set.
 */
const SQLSTATE_CLASSES: ReadonlySet<string> = new Set([
  "00", "01", "02", "03", "08", "09", "0A", "0B", "0F", "0L", "0P", "0Z", "20", "21", "22", "23", "24", "25", "26", "27", "28", "2B",
  "2D", "2F", "34", "38", "39", "3B", "3D", "3F", "40", "42", "44", "53", "54", "55", "57", "58", "72", "F0", "HV", "P0", "XX", "RH",
]);
/** One property read, contained: a throwing getter or a proxy trap reads as undefined (fence-authority-marker `field`). */
function field(e: unknown, k: string): unknown {
  if (typeof e !== "object" || e === null) return undefined;
  try { return (e as Record<string, unknown>)[k]; } catch { return undefined; }
}
const str = (v: unknown): string => (typeof v === "string" ? v : "");
/**
 * The closed label of an `internal_error`'s cause, from STRUCTURED fields only and always a member of a fixed set (the
 * marker's markerErrorClass pattern): never message text, a class name, a key or an id, and it never throws.
 * - an ObjectStoreError: `store_<code>`, or `store_<code>_<transport cause>` when the store recorded one (both checked
 *   against the store's closed sets);
 * - the pipeline's own errors (drain lock and ledger, ingest write, canonical read): their closed code; a
 *   LedgerUnavailableError: `ledger_store_<store code>` or `ledger_other`;
 * - a Postgres error (a `severity` and a 5-character code of a known class): `sqlstate_<class>`;
 * - a transport failure (storeTransportCause): `transport_<cause>`;
 * - the bounded read's ObjectTooLargeError: `object_too_large`;
 * - anything else, and any failure to classify: `other_error`.
 */
export function internalErrorCode(error: unknown): string {
  try {
    if (isObjectStoreError(error)) {
      const code = str(field(error, "code")), t = field(error, "transportCause");
      if (!STORE_CODES.has(code)) return INTERNAL_ERROR_OTHER;
      if (t === undefined || t === "other") return `store_${code}`;
      return typeof t === "string" && TRANSPORT_CAUSES.has(t) ? `store_${code}_${t}` : INTERNAL_ERROR_OTHER;
    }
    if (error instanceof ObjectTooLargeError) return "object_too_large";
    const code = str(field(error, "code"));
    if (error instanceof DrainLockError || error instanceof DrainLedgerError || error instanceof IngestWriteError || error instanceof CanonicalReadError)
      return PIPELINE_CODES.has(code) ? code : INTERNAL_ERROR_OTHER;
    if (error instanceof LedgerUnavailableError)
      return code.startsWith("ledger_store_") && STORE_CODES.has(code.slice("ledger_store_".length)) ? code : "ledger_other";
    if (/^[0-9A-Z]{5}$/u.test(code) && typeof field(error, "severity") === "string" && SQLSTATE_CLASSES.has(code.slice(0, 2)))
      return `sqlstate_${code.slice(0, 2).toLowerCase()}`;
    if (typeof error !== "object" || error === null) return INTERNAL_ERROR_OTHER;
    const transport = storeTransportCause(error);
    return transport !== "other" && TRANSPORT_CAUSES.has(transport) ? `transport_${transport}` : INTERNAL_ERROR_OTHER;
  } catch {
    return INTERNAL_ERROR_OTHER;
  }
}

/**
 * Count one `internal_error` cause into `summary` (DrainSummary.internal_error_causes). Contained: it never throws, so
 * the diagnosis can never change the outcome the caller notes (a failure counts as `<site>__other_error`).
 */
export function countInternalErrorCause(summary: DrainSummary, site: InternalErrorSite, error: unknown): void {
  const causes = (summary.internal_error_causes ??= {});
  let entry = `${site}__${internalErrorCode(error)}`;
  // Never reached by the fixed labels above (the longest is well under 64): a guard, so the receipt is never refused.
  if (!RECEIPT_KEY.test(entry)) entry = `${site}__${INTERNAL_ERROR_OTHER}`;
  if (!Object.hasOwn(causes, entry) && Object.keys(causes).length >= INTERNAL_ERROR_CAUSES_MAX) entry = "overflow";
  causes[entry] = (causes[entry] ?? 0) + 1;
}

function emptySummary(mode: DrainSummary["mode"]): DrainSummary {
  return {
    mode, orgs: 0, listed: 0, foreign_keys: 0,
    objects: Object.fromEntries(OUTCOMES.map((o) => [o, 0])) as Record<ObjectOutcome, number>,
    lines: { candidate: 0, written: 0, fenced: 0, stale: 0, already_stored: 0, materialized: 0, revision_conflict: 0, not_kept: 0 },
    rematerialize_revisited: 0,
    sessions_written: 0, rearmed: 0, hold_failures: 0, holds_pruned: 0, orgs_without_authority: 0, fence_assumed_empty: 0, write_failures: {}, stopped: "complete", resume: "none",
  };
}

type Decoded = { header: StagedHeader; groups: Group[]; sha256: string };
type Read = { kind: "live"; decoded: Decoded } | { kind: "redacted"; barrier: Record<string, unknown> } | { kind: "vanished" | "corrupt" | "key_mismatch" } | { kind: "internal_error"; error: unknown };

/** Validate a decoded staged object against its key and the buffered line contract. */
export function validateStaged(key: StagedKeyParts, packedSha256: string, header: StagedHeader, groups: Group[]): "ok" | "corrupt" | "key_mismatch" {
  const h = header as unknown as Record<string, unknown>;
  if (h.publication_state !== "buffered" || !ident(h.org_id) || !ident(h.workspace_id) || !ident(h.origin_id) || !ident(h.user_id) ||
      typeof h.batch_digest !== "string" || !HEX64.test(h.batch_digest) || typeof h.received_at !== "string" || !Number.isFinite(Date.parse(h.received_at)) ||
      !Array.isArray(h.groups) || h.groups.length === 0 || h.groups.length > 500) return "corrupt";
  if (header.org_id !== key.orgId || layoutComponent(header.workspace_id) !== key.workspace ||
      liveMachineId(header.workspace_id, header.origin_id, header.user_id) !== key.machine ||
      sha256Hex(header.batch_digest).slice(0, 32) !== key.batch32 || sha256Hex(header.claim_token).slice(0, 32) !== key.claim32 ||
      packedSha256.slice(0, 16) !== key.content16) return "key_mismatch";
  for (const g of groups) {
    if (!ident(g.source) || !ident(g.sessionId) || g.lines.length === 0 || g.meta?.length !== g.lines.length) return "corrupt";
    const origin = g.source === NO_SESSION_HARNESS && g.sessionId === NO_SESSION_ID;
    for (let i = 0; i < g.lines.length; i++) {
      const [revisionId, digest, source, sessionId] = g.meta[i]! as LineMeta;
      if (!ident(revisionId) || typeof digest !== "string" || !HEX64.test(digest) || !ident(source)) return "corrupt";
      if (sessionId === null ? !origin : !(ident(sessionId) && source === g.source && sessionId === g.sessionId)) return "corrupt";
      let line: unknown;
      try {
        line = JSON.parse(g.lines[i]!);
      } catch {
        return "corrupt";
      }
      if (!isObject(line) || !ident(line.record_id) || line.origin_id !== header.origin_id || typeof line.revision !== "string" ||
          !/^[1-9][0-9]{0,15}$/.test(line.revision) || !Number.isSafeInteger(Number(line.revision)) ||
          (line.operation !== "upsert" && line.operation !== "delete")) return "corrupt";
    }
  }
  return "ok";
}

async function readStagedObject(store: ObjectStore, key: string, parts: StagedKeyParts, decompress: (b: Uint8Array) => Uint8Array): Promise<Read> {
  let object;
  try {
    object = await store.getObject(objectKey(key));
  } catch (error) {
    if (isObjectStoreError(error, "not_found")) return { kind: "vanished" };
    // A store that reads the body inside the call (timedReads with maxBytes) refuses an oversized one here.
    if (error instanceof ObjectTooLargeError) return { kind: "corrupt" };
    throw error;
  }
  let packed: Uint8Array;
  try {
    packed = await boundedRead(object.body, BUFFER_STAGE_MAX_BYTES);
  } catch (error) {
    if (error instanceof ObjectTooLargeError) return { kind: "corrupt" };
    throw error;
  }
  // buffered-gc.ts ensureBufferedBarrier: the original key overwritten by a small JSON redaction barrier.
  if (packed[0] === 0x7b) {
    try {
      const v = JSON.parse(decoder.decode(packed)) as { kind?: unknown };
      return isObject(v) && v.kind === "buffered-redaction" ? { kind: "redacted", barrier: v } : { kind: "corrupt" };
    } catch {
      return { kind: "corrupt" };
    }
  }
  try {
    const raw = decompress(packed);
    if (raw.byteLength > BUFFER_STAGE_MAX_BYTES) return { kind: "corrupt" };
    const { header, groups } = decodeStaged(raw);
    const sha256 = sha256Hex(packed);
    const verdict = validateStaged(parts, sha256, header, groups);
    return verdict === "ok" ? { kind: "live", decoded: { header, groups, sha256 } } : { kind: verdict };
  } catch {
    return { kind: "corrupt" };
  }
}

/**
 * The verifier's view of one staged object (drain-materialization.ts verifyDrainMaterialization): `live` with its
 * decoded content (validated against its key), `redacted` only for a VERIFIED redaction barrier (buffered-gc.ts
 * ensureBufferedBarrier: v 1, kind buffered-redaction, and an original_sha256 whose first 16 hex characters are the
 * key's content16, so the barrier is bound to the stage it replaced), else why its bytes are unavailable: `vanished`
 * (listed, then gone), `corrupt` (undecodable, oversized, or a barrier that does not bind this key) or `key_mismatch`
 * (decoded, but not the object its key names). Only `redacted` is an exclusion; the others fail the proof.
 * Throws on a storage failure.
 */
export type StagedRead = { kind: "live"; decoded: Decoded } | { kind: "redacted" | "vanished" | "corrupt" | "key_mismatch" };
export async function readLiveStaged(store: ObjectStore, key: string, decompress: (b: Uint8Array) => Uint8Array): Promise<StagedRead> {
  const parts = parseStagedKey(key);
  if (!parts) return { kind: "key_mismatch" };
  const read = await readStagedObject(store, key, parts, decompress);
  if (read.kind === "live") return read;
  if (read.kind === "redacted") {
    const b = read.barrier;
    const bound = b.v === 1 && typeof b.original_sha256 === "string" && /^[0-9a-f]{64}$/.test(b.original_sha256) && b.original_sha256.slice(0, 16) === parts.content16;
    return { kind: bound ? "redacted" : "corrupt" };
  }
  return { kind: read.kind === "vanished" || read.kind === "key_mismatch" ? read.kind : "corrupt" };
}

// ---- listing ----

interface BatchGroup {
  /** Staged keys sharing one `…/b=<batch32>-` prefix, in key order. */
  staged: string[];
  markers: Set<string>;
  /** Staged keys with an accepted-stage sidecar (0005 step 0b). */
  accepted: Set<string>;
  /** Staged keys the export superseded (left SQL's candidate set after an earlier sidecar): never written. */
  superseded: Set<string>;
  /** Whether this org's accepted-stage export completed (its completion object exists and is valid). */
  exportComplete: boolean;
  /** The org's fence authority, as admission requires it (ledger-s3 requireFenceAuthority). */
  authority: Authority;
  lastKey: string;
}

/**
 * Listed keys grouped by `…/m=…/b=<batch32>`. Every object of one batch digest (retries with other
 * claim tokens, a GC replacement, their markers) sorts contiguously, so the group is complete.
 */
type Authority = "ok" | "missing" | "invalid" | "stopped";

/**
 * Exactly admission's rule (ledger-s3 requireFenceAuthority): the deployment-wide stop first (present, valid or not:
 * "stopped", every org), then the org's own marker
 * (`.ledger/fence-authority/<org>.json`, with that orgId), else the deployment-wide one; a present but invalid
 * per-org marker refuses outright. The marker attests the drain's own preconditions (fence, ownership and revision
 * backfills complete, control mirror on, re-arm sweeper live, Worker HTTP admission off).
 */
async function orgAuthority(store: ObjectStore, keyRoot: string, orgId: string): Promise<Authority> {
  const read = async (key: string) => {
    const got = await readText(store, key, 64 * 1024);
    if (!got) return null;
    try {
      return { v: JSON.parse(got.text) as unknown };
    } catch {
      return { v: undefined };
    }
  };
  try {
    if (await read(fenceAuthorityStopKey(keyRoot))) return "stopped";
    const org = await read(orgFenceAuthorityKey(keyRoot, orgId));
    if (org) return validOrgFenceAuthority(org.v) && (org.v as { orgId: string }).orgId === orgId ? "ok" : "invalid";
    const all = await read(fenceAuthorityKey(keyRoot));
    if (!all) return "missing";
    return validFenceAuthority(all.v) ? "ok" : "invalid";
  } catch {
    return "invalid";
  }
}

/** The refusal for a non-"ok" authority. */
function authorityOutcome(a: Exclude<Authority, "ok">): ObjectOutcome {
  return a === "missing" ? "fence_authority_missing" : a === "stopped" ? "fence_authority_stopped" : "fence_authority_invalid";
}

async function* batchGroups(store: ObjectStore, prefix: string, startAfter: string | undefined, summary: DrainSummary, exportComplete: boolean, authority: Authority): AsyncGenerator<BatchGroup> {
  let current: (BatchGroup & { id: string }) | null = null;
  let cursor: string | undefined;
  do {
    const page = await store.list(objectKey(prefix), cursor);
    cursor = page.nextCursor;
    for (const item of page.items) {
      const key = String(item.key);
      if (startAfter !== undefined && key <= startAfter) continue;
      const suffix = [DRAINED_SUFFIX, ACCEPTED_SUFFIX, SUPERSEDED_SUFFIX].find((x) => key.endsWith(x)) ?? "";
      const staged = suffix ? key.slice(0, -suffix.length) : key;
      const parts = parseStagedKey(staged);
      if (!parts) {
        summary.foreign_keys++;
        continue;
      }
      const id = staged.slice(0, staged.lastIndexOf("/b=") + 3 + 32);
      if (current && current.id !== id) {
        yield current;
        current = null;
      }
      current ??= { id, staged: [], markers: new Set(), accepted: new Set(), superseded: new Set(), exportComplete, authority, lastKey: key };
      current.lastKey = key;
      if (!suffix) current.staged.push(key);
      else if (suffix === DRAINED_SUFFIX) current.markers.add(staged);
      else if (suffix === SUPERSEDED_SUFFIX) current.superseded.add(staged);
      else current.accepted.add(staged);
    }
  } while (cursor);
  if (current) yield current;
}

// ---- locks ----

/** Per-key FIFO mutex; multi-key acquisition in sorted order, so two batches never deadlock. */
class KeyedLocks {
  readonly #tails = new Map<string, Promise<void>>();
  async acquire(keys: string[]): Promise<() => void> {
    const releases: (() => void)[] = [];
    for (const key of [...new Set(keys)].sort()) releases.push(await this.#one(key));
    return () => releases.reverse().forEach((r) => r());
  }
  async #one(key: string): Promise<() => void> {
    const prev = this.#tails.get(key) ?? Promise.resolve();
    let release!: () => void;
    const mine = new Promise<void>((r) => (release = r));
    const tail = prev.then(() => mine);
    this.#tails.set(key, tail);
    await prev;
    return () => {
      release();
      if (this.#tails.get(key) === tail) this.#tails.delete(key);
    };
  }
}

// ---- per-user holds (finding 4) ----

/** Fence-authority re-read interval during a run, as admission's cache. */
export const AUTHORITY_TTL_MS = 60_000;
export interface DrainHold { v: 1; kind: "buffered-drain-hold"; keys: string[] }
export const drainHoldKey = (keyRoot: string, t: LedgerTenant) =>
  `${keyRoot}/.drain/holds/${sha256Hex(JSON.stringify([t.orgId, t.workspaceId, t.userId])).slice(0, 32)}.json`;
export function parseDrainHold(text: string): DrainHold | null {
  try {
    const v = JSON.parse(text) as Record<string, unknown>;
    return isObject(v) && v.v === 1 && v.kind === "buffered-drain-hold" && Array.isArray(v.keys) && v.keys.every((k) => typeof k === "string" && parseStagedKey(k) !== null)
      ? (v as unknown as DrainHold) : null;
  } catch {
    return null;
  }
}

// ---- the run lock ----

/**
 * One drain process at a time: a create-only lease at `<keyRoot>/.drain/lock.json`, renewed by CAS. Each lease takes
 * a FENCING TOKEN one above the previous holder's; a run re-checks its lease (renewed in time, not taken over)
 * before every mutation, and stops in-flight batches the moment it is not, so a stalled holder whose lease expired
 * never writes beside the next one. The same lease guards the accepted-stage export (its own key).
 */
export const DRAIN_LOCK_TTL_MS = 15 * 60_000;
export const drainLockKey = (keyRoot: string) => `${keyRoot}/.drain/lock.json`;
/** The accepted-stage export's lease (accepted-stage-export.ts): the drain and the export exclude each other. */
export const exportLockKey = (keyRoot: string) => `${keyRoot}/.drain/export-lock.json`;
interface DrainLockBody { v: 1; kind: "buffered-drain-lock"; holder: string; expiresAtMs: number; token?: number }

/** The closed code a run reports when its lease release failed (the lease then runs out its TTL). */
export const DRAIN_LEASE_RELEASE_FAILED = "drain_lease_release_failed";

export class DrainLockError extends Error {
  constructor(readonly code: "drain_locked" | "drain_peer_locked" | "drain_lock_invalid" | "drain_lock_lost") {
    super(code);
    this.name = "DrainLockError";
  }
}

async function readLock(store: ObjectStore, key: string): Promise<{ body: DrainLockBody; version: ObjectVersion } | null> {
  const got = await readText(store, key, 64 * 1024);
  if (!got) return null;
  let v: unknown;
  try {
    v = JSON.parse(got.text);
  } catch {
    throw new DrainLockError("drain_lock_invalid");
  }
  // Fail closed: a lock this code cannot read is held.
  if (!isObject(v) || v.v !== 1 || v.kind !== "buffered-drain-lock" || typeof v.holder !== "string" || !Number.isSafeInteger(v.expiresAtMs) ||
      (v.token !== undefined && (!Number.isSafeInteger(v.token) || (v.token as number) < 0))) throw new DrainLockError("drain_lock_invalid");
  return { body: v as unknown as DrainLockBody, version: got.version };
}

/** The dry run never writes the lock, but still refuses to run beside a live drain. */
export async function assertDrainUnlocked(store: ObjectStore, keyRoot: string, nowMs: number, key = drainLockKey(keyRoot)): Promise<void> {
  const held = await readLock(store, key);
  if (held && held.body.expiresAtMs > nowMs) throw new DrainLockError("drain_locked");
}

/**
 * The drain and the accepted-stage export never run beside each other (an export rewrites the verdicts a drain acts
 * on): each refuses, in both modes, while the other's lease is live (`drain_peer_locked`; unreadable is held).
 */
export async function assertPeerUnlocked(store: ObjectStore, peerKey: string, nowMs: number): Promise<void> {
  const held = await readLock(store, peerKey);
  if (held && held.body.expiresAtMs > nowMs) throw new DrainLockError("drain_peer_locked");
}

/**
 * Take this run's lease, THEN check the peer's: two runs starting together both see the other and both refuse, never
 * both run. A refused lease is expired in place.
 */
export async function acquireExclusiveLock(store: ObjectStore, keyRoot: string, opts: { holder: string; ttlMs: number; now: () => number; key?: string; peerKey: string }): Promise<DrainLease> {
  const lease = await acquireDrainLock(store, keyRoot, opts);
  try {
    await assertPeerUnlocked(store, opts.peerKey, opts.now());
  } catch (error) {
    await lease.release();
    throw error;
  }
  return lease;
}

export interface DrainLease {
  /** The fencing token of this lease (one above the previous holder's). */
  readonly token: number;
  renew(): Promise<void>;
  /**
   * True while the lease is held and its last renewal is more than a third of the TTL from expiry: checked before
   * every mutation and before every canonical put.
   */
  alive(): boolean;
  /**
   * Expire the lease in place. Never throws: false when the write failed (the lease then runs out its TTL), true
   * otherwise (released, or lost to another holder, which is theirs to keep).
   */
  release(): Promise<boolean>;
}

/** Take the lease: create-only, or CAS over an expired one. A live lease (anyone's) refuses. */
export async function acquireDrainLock(store: ObjectStore, keyRoot: string, opts: { holder: string; ttlMs: number; now: () => number; key?: string }): Promise<DrainLease> {
  const key = opts.key ?? drainLockKey(keyRoot);
  const held = await readLock(store, key);
  if (held && held.body.expiresAtMs > opts.now()) throw new DrainLockError("drain_locked");
  const token = (held?.body.token ?? 0) + 1;
  const body = (expiresAtMs: number) => encoder.encode(JSON.stringify({ v: 1, kind: "buffered-drain-lock", holder: opts.holder, expiresAtMs, token } satisfies DrainLockBody));
  let version: ObjectVersion;
  let expiresAt = opts.now() + opts.ttlMs;
  let lost = false;
  try {
    version = (await store.put(objectKey(key), body(expiresAt), held ? { ifMatch: held.version, contentType: "application/json" } : { ifNoneMatch: true, contentType: "application/json" })).version;
  } catch (error) {
    // Another process took it between the read and the write.
    if (isObjectStoreError(error, "precondition_failed") || isObjectStoreError(error, "already_exists")) throw new DrainLockError("drain_locked");
    throw error;
  }
  return {
    token,
    async renew() {
      const next = opts.now() + opts.ttlMs;
      try {
        version = (await store.put(objectKey(key), body(next), { ifMatch: version, contentType: "application/json" })).version;
        expiresAt = next;
      } catch (error) {
        if (isObjectStoreError(error, "precondition_failed") || isObjectStoreError(error, "already_exists")) {
          lost = true;
          throw new DrainLockError("drain_lock_lost");
        }
        throw error;
      }
    },
    alive() {
      // A safety margin: dead a third of the TTL before expiry (one missed renewal), never at the edge.
      return !lost && opts.now() < expiresAt - Math.floor(opts.ttlMs / 3);
    },
    async release() {
      // Expire it in place (the drain never deletes). A lost lease is someone else's now: leave it.
      if (lost) return true;
      return store.put(objectKey(key), body(0), { ifMatch: version, contentType: "application/json" }).then(() => true, () => false);
    },
  };
}

// ---- the drain ----

export interface DrainOptions {
  store: ObjectStore;
  keyRoot: string;
  /** Orgs to drain. Required: discovery (a delimiter listing) is the caller's (scripts/buffered-drain.ts). */
  orgs: string[];
  dryRun: boolean;
  /**
   * Dry run only: classify a user with no fence object as if the fence were empty (counted in
   * `fence_assumed_empty`), so a dry run before the backfill still measures the backlog. Refused with
   * `dryRun: false`: an execute run never writes for an unbackfilled user.
   */
  assumeEmptyFence?: boolean;
  /** Lease TTL for the run lock (renewed every third of it). Default DRAIN_LOCK_TTL_MS. */
  lockTtlMs?: number;
  /** Clock-skew margin around the last reset. Default RESET_MARGIN_DEFAULT_MS; below RESET_MARGIN_MIN_MS refuses. */
  resetMarginMs?: number;
  /** Lease holder id (no personal data). Default a random `drain-<uuid>`. */
  lockHolder?: string;
  /** Ledger override (tests; later ledger-s3.ts). Default: s3DrainLedger over `store`. */
  ledger?: DrainLedger;
  decompress: (bytes: Uint8Array) => Uint8Array;
  /** Resume: skip every key at or before this one (S3 key order). */
  startAfter?: string;
  concurrency?: number;
  /** Stop pulling new batches after this many staged objects. */
  maxObjects?: number;
  /**
   * Execute only (refused in a dry run). Called with the low watermark: every object at or before it reached a
   * terminal outcome (TERMINAL_OUTCOMES). It never passes an object left for a rerun, so a run whose first such
   * object is early keeps resuming from there: that object is retried, and the marked ones after it are skipped
   * cheaply. Persist it to resume.
   */
  onCheckpoint?: (key: string, checkpoint: DrainCheckpoint) => void | Promise<void>;
  /**
   * Resume from a checkpoint `onCheckpoint` produced. Used only if every org at or before its key still has the export
   * generation it recorded; otherwise the run starts from the beginning (`summary.resume`). Exclusive with startAfter,
   * which is an operator's explicit key and is not checked against the export.
   */
  resume?: DrainCheckpoint;
  /** Called after each batch group with the running summary (counts only). */
  onProgress?: (summary: DrainSummary) => void;
  /**
   * A stop the caller raises mid-run (scripts/buffered-drain.ts: the ledger-home re-check's sticky refusal): checked
   * before each batch group like a lost lease. Once it returns an error, no new group starts, in-flight groups finish
   * (their ledger writes already refuse), the lease is released, and the run throws that error instead of returning
   * a summary.
   */
  halt?: () => unknown;
  /**
   * Recovery of a pre-materialization drain: a stage whose `drained` marker predates materialization (no
   * `materialization: 1`; main's drain counted FULL-indexed lines `already_stored` and wrote none of them) is drained
   * again instead of skipped as `already_drained`. Every check of a first drain applies (export verdict, fence,
   * authority, holds); lines the canonical session holds stay `already_stored`, so the rerun writes only the missing
   * bytes. The legacy marker is create-only and stays as it is, so each run in this mode revisits it (idempotent).
   * `pre_reset` markers are never revisited.
   */
  rematerialize?: boolean;
  now?: () => Date;
  sleep?: (ms: number) => Promise<void>;
  random?: () => number;
  /**
   * Attempts per staged-object and accepted-sidecar read on the store's `transient` (a throttle, 408/429, 5xx, or a
   * read timeout), the first included; default DRAIN_TRANSIENT_ATTEMPTS. 1 = no retry. Only those two reads (the
   * export's retryTransient policy); no write is ever retried here.
   */
  transientAttempts?: number;
  /** Per attempt of those two reads, milliseconds (the export's timedReads); default DRAIN_REQUEST_TIMEOUT_MS. */
  requestTimeoutMs?: number;
}

/** DrainOptions.transientAttempts default: the export's (EXPORT_TRANSIENT_ATTEMPTS). */
export const DRAIN_TRANSIENT_ATTEMPTS = TRANSIENT_ATTEMPTS;
/** DrainOptions.requestTimeoutMs default: the export's (EXPORT_REQUEST_TIMEOUT_MS). */
export const DRAIN_REQUEST_TIMEOUT_MS = REQUEST_TIMEOUT_MS;

/** S3 key order for org prefixes: compare `<org>/`, not `<org>` (`a-b/` sorts before `a/`). */
const orgOrder = (orgs: string[]) => [...new Set(orgs)].sort((a, b) => (`${a}/` < `${b}/` ? -1 : `${a}/` > `${b}/` ? 1 : 0));

export async function drainBufferedBatches(opts: DrainOptions): Promise<DrainSummary> {
  const summary = emptySummary(opts.dryRun ? "dry_run" : "execute");
  const concurrency = opts.concurrency ?? 4;
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > MAX_DRAIN_CONCURRENCY) throw new Error("drain_concurrency_invalid");
  if (opts.maxObjects !== undefined && (!Number.isSafeInteger(opts.maxObjects) || opts.maxObjects < 1)) throw new Error("drain_max_objects_invalid");
  if (!/^[a-z0-9][a-z0-9-]{0,62}$/.test(opts.keyRoot)) throw new Error("drain_key_root_invalid");
  for (const org of opts.orgs) if (!/^(?!\.)[A-Za-z0-9._-]{1,128}$/.test(org)) throw new Error("drain_org_invalid");
  if (opts.assumeEmptyFence && !opts.dryRun) throw new Error("drain_assume_empty_fence_requires_dry_run");
  // A dry run writes nothing, so a watermark it recorded would let --execute skip everything it only classified.
  if (opts.dryRun && opts.onCheckpoint) throw new Error("drain_checkpoint_requires_execute");
  if (opts.resume && opts.startAfter !== undefined) throw new Error("drain_resume_and_start_after");
  const lockTtlMs = opts.lockTtlMs ?? DRAIN_LOCK_TTL_MS;
  if (!Number.isSafeInteger(lockTtlMs) || lockTtlMs < 1_000) throw new Error("drain_lock_ttl_invalid");
  const resetMarginMs = opts.resetMarginMs ?? RESET_MARGIN_DEFAULT_MS;
  if (!Number.isSafeInteger(resetMarginMs) || resetMarginMs < RESET_MARGIN_MIN_MS) throw new Error("drain_reset_margin_invalid");
  const transientAttempts = opts.transientAttempts ?? DRAIN_TRANSIENT_ATTEMPTS;
  if (!Number.isInteger(transientAttempts) || transientAttempts < 1 || transientAttempts > 10) throw new Error("drain_transient_attempts_invalid");
  const requestTimeoutMs = opts.requestTimeoutMs ?? DRAIN_REQUEST_TIMEOUT_MS;
  if (!Number.isInteger(requestTimeoutMs) || requestTimeoutMs < 1 || requestTimeoutMs > 600_000) throw new Error("drain_request_timeout_invalid");
  const raw = opts.dryRun ? readOnlyStore(opts.store) : opts.store;
  // Every mutation but the lease's own goes through `store`, which refuses a put the moment the lease is not
  // fresh (DrainLockError: never retried by the writer), so a long write stops between any two objects.
  const store = opts.dryRun ? raw : leaseGuardedStore(raw, () => leaseOk());
  /**
   * The staged-object and accepted-sidecar reads only (drainGroup): each attempt bounded in time and in bytes (that
   * read's own limit, enforced while the body streams, as before), retried on `transient` as the export does. Over a
   * read-only view, so nothing written through it could ever be replayed.
   */
  const retriedReads = (maxBytes: number) => retryTransient(
    timedReads(readOnlyStore(store), requestTimeoutMs, { maxBytes }),
    transientAttempts, opts.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms))), opts.random,
  );
  const stagedReads = retriedReads(BUFFER_STAGE_MAX_BYTES);
  const sidecarReads = retriedReads(ACCEPTED_MAX_BYTES);
  const ledger = opts.ledger ?? s3DrainLedger(store, opts.keyRoot, { ...(opts.sleep ? { sleep: opts.sleep } : {}), ...(opts.random ? { random: opts.random } : {}) });
  const target: WriteTarget = {
    store, keyRoot: opts.keyRoot,
    // SCRUB_ENGINE routing, as every production write constructor (scrub-cutover-reachability.test.ts).
    ...routedRawChunkSealerDeps(),
    ...(opts.now ? { now: opts.now } : {}),
    ...(opts.sleep ? { sleep: opts.sleep } : {}),
    ...(opts.random ? { random: opts.random } : {}),
  };
  const nowMs = () => (opts.now ?? (() => new Date()))().getTime();
  let lease: DrainLease | undefined;
  let lockLost: unknown;
  let leaseReleaseFailed = false;
  let renewTimer: ReturnType<typeof setInterval> | undefined;
  if (opts.dryRun) {
    await assertDrainUnlocked(opts.store, opts.keyRoot, nowMs());
    await assertPeerUnlocked(opts.store, exportLockKey(opts.keyRoot), nowMs());
  } else {
    lease = await acquireExclusiveLock(raw, opts.keyRoot, { holder: opts.lockHolder ?? `drain-${randomUUID()}`, ttlMs: lockTtlMs, now: nowMs, peerKey: exportLockKey(opts.keyRoot) });
    let renewing = false;
    renewTimer = setInterval(() => {
      if (renewing || lockLost !== undefined) return;
      renewing = true;
      lease!.renew().catch((e) => { lockLost ??= e; }).finally(() => { renewing = false; });
    }, Math.max(500, Math.floor(lockTtlMs / 3)));
  }
  const locks = new KeyedLocks();
  /**
   * Slot-entry lines this run wrote, by (shard, record, revision, digest): a later stage of the run carrying the same
   * line (a duplicate stage) counts it already_stored instead of appending it again. Updated under the shard lock.
   */
  const materializedThisRun = new Set<string>();
  const orgs = orgOrder(opts.orgs);
  /**
   * Each org's accepted-stage export generation for this run (`completedAtMs`, or null: no valid completion, so nothing of
   * the org is written). Read once: the export and the drain exclude each other by lease, so it cannot change mid-run.
   */
  const generations = new Map<string, number | null>();
  for (const org of orgs) {
    let gen: number | null = null;
    try {
      const got = await readText(opts.store, acceptedCompleteKey(opts.keyRoot, org), 64 * 1024);
      gen = got ? (parseAcceptedComplete(got.text)?.completedAtMs ?? null) : null;
    } catch {
      gen = null;
    }
    generations.set(org, gen);
  }
  const orgOf = (key: string) => parseStagedKey(stripSidecar(key))!.orgId;
  /** The generations of every listed org at or before `key`'s org (S3 key order). */
  const exportsUpTo = (key: string): Record<string, number | null> => {
    const upto = `${orgOf(key)}/`;
    return Object.fromEntries(orgs.filter((o) => `${o}/` <= upto).map((o) => [o, generations.get(o) ?? null]));
  };
  let startAfter = opts.startAfter;
  if (opts.resume) {
    const now = exportsUpTo(opts.resume.key);
    const same = Object.entries(now).every(([o, g]) => Object.hasOwn(opts.resume!.exports, o) && opts.resume!.exports[o] === g);
    if (same) {
      startAfter = opts.resume.key;
      summary.resume = "resumed";
    } else summary.resume = "reset_export_changed";
  }
  summary.orgs = orgs.length;

  /**
   * Admission's fence authority per org (the deployment-wide stop included), re-read at most every AUTHORITY_TTL_MS
   * (as admission's cache): per group before its writes, and once more before each batch's first canonical byte.
   */
  const authorities = new Map<string, { value: Authority; at: number }>();
  async function currentAuthority(org: string): Promise<Authority> {
    const hit = authorities.get(org);
    if (hit && nowMs() - hit.at < AUTHORITY_TTL_MS) return hit.value;
    const value = await orgAuthority(opts.store, opts.keyRoot, org);
    authorities.set(org, { value, at: nowMs() });
    return value;
  }
  /** The run's lease is held and fresh: checked before every mutation (the dry run has none). */
  function leaseOk(): boolean {
    return opts.dryRun || (lockLost === undefined && lease !== undefined && lease.alive());
  }

  /**
   * Per-user hold (finding 4): a batch whose canonical write may have landed without its index entries holds its
   * user. Until that batch drains (re-deriving those entries from the same staged lines before anything else of
   * the user is written), every other batch of the user is `user_hold`; in the failing run the user is also
   * `user_stopped`. Durable, so a rerun honours it; never deleted, emptied by CAS.
   *
   * The hold is an INTENT: a batch adds itself before its first canonical byte (refused, `hold_failed`, if that
   * write fails) and removes itself only after its index merge, so a SIGKILL, OOM or host death mid-write still
   * leaves it. `intents` are this run's own in-flight entries: they do not hold the user's other batches (a failure
   * stops the user through `stoppedUsers` instead); every other entry, from an earlier run, does.
   *
   * Every terminal outcome releases the batch's entry: `drained` after its index merge, `pre_reset` and an
   * `ambiguous_replacement` before they end (the batch is never drained), each BEFORE its marker. A batch with no
   * readable header (`redacted`, `vanished`, `corrupt`, `key_mismatch`) cannot name its user, so the user's next batch
   * prunes the entry (`liveHold`), as it does an entry whose batch was already marked. Pruning an undrainable entry
   * gives up re-deriving its index entries: the records an earlier partial write landed stay unindexed (the reader's
   * fold still refuses an equal revision with other content). Counted in `holds_pruned`.
   */
  const stoppedUsers = new Set<string>();
  const intents = new Set<string>();
  const holds = new Map<string, Promise<DrainHold | "invalid" | null>>();
  const holdKeyOf = (t: LedgerTenant) => drainHoldKey(opts.keyRoot, t);
  const userKeyOf = (t: LedgerTenant) => JSON.stringify([t.orgId, t.workspaceId, t.userId]);
  function readHold(t: LedgerTenant, fresh = false) {
    const uk = userKeyOf(t);
    if (fresh || !holds.has(uk)) holds.set(uk, readText(opts.store, holdKeyOf(t), 1024 * 1024).then((got) => (got ? parseDrainHold(got.text) ?? "invalid" : null), () => "invalid" as const));
    return holds.get(uk)!;
  }
  /**
   * An entry that holds nothing: its batch was marked (a crash after its marker, or a run before releases preceded
   * marks), or its staged object can never drain (UNDRAINABLE_READS). Checked once per run per entry; a storage
   * error is not settled (the entry keeps holding).
   */
  const settledCache = new Map<string, Promise<boolean>>();
  function settled(key: string): Promise<boolean> {
    if (!settledCache.has(key)) settledCache.set(key, (async () => {
      if (await readText(opts.store, key + DRAINED_SUFFIX, 64 * 1024)) return true;
      // A later export found it no longer a candidate: never written again (stage_superseded).
      if (await readText(opts.store, key + SUPERSEDED_SUFFIX, 64 * 1024)) return true;
      const parts = parseStagedKey(key);
      if (!parts) return false;
      return UNDRAINABLE_READS.has((await readStagedObject(opts.store, key, parts, opts.decompress)).kind);
    })().catch(() => false));
    return settledCache.get(key)!;
  }
  /**
   * The user's hold without its settled entries from earlier runs (never `self`, never this run's intents). An
   * execute run also removes them from storage; a failed removal fails closed (`invalid`: the user is held).
   */
  async function liveHold(t: LedgerTenant, self: string, fresh = false): Promise<DrainHold | "invalid" | null> {
    const hold = await readHold(t, fresh);
    if (hold === null || hold === "invalid") return hold;
    const stale = new Set<string>();
    for (const k of hold.keys) if (k !== self && !intents.has(k) && (await settled(k))) stale.add(k);
    if (!stale.size) return hold;
    if (!opts.dryRun) {
      try {
        await editHold(t, (ks) => ks.filter((k) => !stale.has(k)));
      } catch {
        summary.hold_failures++;
        return "invalid";
      }
      summary.holds_pruned += stale.size;
    }
    return { ...hold, keys: hold.keys.filter((k) => !stale.has(k)) };
  }
  /** Held back: an unreadable hold (fail closed), or entries from an earlier run that do not include this batch. */
  function heldBack(hold: DrainHold | "invalid" | null, key: string): boolean {
    if (hold === "invalid") return true;
    const earlier = (hold?.keys ?? []).filter((k) => !intents.has(k));
    return earlier.length > 0 && !earlier.includes(key);
  }
  async function editHold(t: LedgerTenant, edit: (keys: string[]) => string[]): Promise<void> {
    const key = holdKeyOf(t);
    for (let attempt = 0; attempt < 16; attempt++) {
      // Same-user batches CAS one hold object (an intent per batch): back off, jittered, on contention.
      if (attempt > 0) await (opts.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms))))(Math.floor((opts.random ?? Math.random)() * Math.min(2_000, 25 * 2 ** attempt)));
      const got = await readText(store, key, 1024 * 1024);
      const cur = got ? parseDrainHold(got.text) : null;
      if (got && !cur) throw new Error("drain_hold_invalid");
      const keys = edit([...(cur?.keys ?? [])]);
      const doc: DrainHold = { v: 1, kind: "buffered-drain-hold", keys };
      if ((cur ? cur.keys : []).length === keys.length && keys.every((k, i) => k === cur!.keys[i])) {
        holds.set(userKeyOf(t), Promise.resolve(doc));
        return;
      }
      try {
        await store.put(objectKey(key), encoder.encode(JSON.stringify(doc)), got ? { ifMatch: got.version, contentType: "application/json" } : { ifNoneMatch: true, contentType: "application/json" });
        holds.set(userKeyOf(t), Promise.resolve(doc));
        return;
      } catch (error) {
        if (!isObjectStoreError(error, "precondition_failed") && !isObjectStoreError(error, "already_exists")) throw error;
      }
    }
    throw new Error("drain_hold_contended");
  }

  async function* allGroups(): AsyncGenerator<BatchGroup> {
    for (const org of orgs) {
      const prefix = `${opts.keyRoot}/${org}/buffered-batches/v1`;
      // Every key under a prefix that sorts before start-after, and does not contain it, is before it.
      if (startAfter !== undefined && `${prefix}/` < startAfter && !startAfter.startsWith(`${prefix}/`)) continue;
      // 0005 step 0b: without this org's completed accepted-stage export, nothing of it is written.
      const complete = generations.get(org) !== null && generations.get(org) !== undefined;
      const authority = await currentAuthority(org);
      if (authority !== "ok") summary.orgs_without_authority++;
      yield* batchGroups(opts.store, prefix, startAfter, summary, complete, authority);
    }
  }

  // Low-watermark checkpointing over concurrent groups.
  let pulled = 0, nextToCommit = 0;
  /** Finished terminal groups (by pull order) not yet under the watermark: their last key. */
  const done = new Map<number, string>();
  /**
   * The earliest group with an object left for a rerun: the watermark never reaches it this run. Groups after it are
   * not kept (they could never be committed), so memory stays bounded by the concurrency however long the run.
   */
  let blockAt = Infinity;
  let checkpointChain: Promise<void> = Promise.resolve();
  let checkpointError: unknown;
  const complete = (seq: number, lastKey: string, terminal: boolean) => {
    if (!terminal) {
      if (seq < blockAt) {
        blockAt = seq;
        for (const s of done.keys()) if (s > blockAt) done.delete(s);
      }
      return;
    }
    if (seq > blockAt) return;
    done.set(seq, lastKey);
    let mark: string | undefined;
    while (nextToCommit < blockAt && done.has(nextToCommit)) {
      mark = done.get(nextToCommit);
      done.delete(nextToCommit++);
    }
    if (mark !== undefined && opts.onCheckpoint) {
      const key = mark;
      checkpointChain = checkpointChain.then(() => (checkpointError === undefined ? opts.onCheckpoint!(key, { v: 1, key, exports: exportsUpTo(key) }) : undefined)).catch((e) => { checkpointError ??= e; });
    }
  };

  let objects = 0;
  let stopPulling = false;
  let fatal: { error: unknown } | undefined;
  const iterator = allGroups();
  try {
  await Promise.all(
    Array.from({ length: concurrency }, async () => {
      for (;;) {
        if (fatal || checkpointError !== undefined || lockLost !== undefined || stopPulling || opts.halt?.() !== undefined) return;
        if (opts.maxObjects !== undefined && objects >= opts.maxObjects) {
          summary.stopped = "max_objects";
          return;
        }
        let next: IteratorResult<BatchGroup>;
        try {
          next = await iterator.next();
        } catch (error) {
          // A listing failure is fatal, but in-flight batches finish first (each is idempotent anyway).
          fatal ??= { error };
          return;
        }
        if (next.done) return;
        const group = next.value;
        // A group never splits: one that would cross the limit is left for the next run (unless it is the first).
        if (opts.maxObjects !== undefined && objects > 0 && objects + group.staged.length > opts.maxObjects) {
          summary.stopped = "max_objects";
          stopPulling = true;
          return;
        }
        const seq = pulled++;
        objects += group.staged.length;
        summary.listed += group.staged.length;
        complete(seq, group.lastKey, await drainGroup(group));
        opts.onProgress?.(summary);
      }
    }),
  );
  await checkpointChain;
  } finally {
    if (renewTimer) clearInterval(renewTimer);
    if (lockLost === undefined && lease && !(await lease.release())) leaseReleaseFailed = true;
  }
  // A failed run says so when its lease could not be released either (it then runs out its TTL): the error carries
  // `leaseRelease: "drain_lease_release_failed"`, which the CLI prints beside the refusal.
  const failWith = (error: unknown): never => {
    if (leaseReleaseFailed && error !== null && typeof error === "object") (error as { leaseRelease?: string }).leaseRelease = DRAIN_LEASE_RELEASE_FAILED;
    throw error;
  };
  // A caller's stop outranks what it caused (refused writes, a listing that failed after it).
  const halted = opts.halt?.();
  if (halted !== undefined) failWith(halted);
  if (fatal) failWith(fatal.error);
  if (checkpointError !== undefined) failWith(checkpointError);
  if (lockLost !== undefined) failWith(lockLost);
  if (leaseReleaseFailed) summary.lease_release = DRAIN_LEASE_RELEASE_FAILED;
  return summary;

  /** Drain one batch group. True when every object of it reached a terminal outcome (the checkpoint may pass it). */
  async function drainGroup(group: BatchGroup): Promise<boolean> {
    let terminal = true;
    const note = (outcome: ObjectOutcome, isTerminal = TERMINAL_OUTCOMES.has(outcome)) => {
      summary.objects[outcome]++;
      if (!isTerminal) terminal = false;
    };
    if (opts.rematerialize) {
      for (const key of [...group.markers]) {
        let legacy: boolean;
        try {
          const got = await readText(store, key + DRAINED_SUFFIX, 64 * 1024);
          const m = got ? (JSON.parse(got.text) as Record<string, unknown>) : null;
          // Only a `drained` outcome can hide unwritten lines; any other outcome (pre_reset, or a marker another writer
          // owns, e.g. an erase's) is final and never revisited.
          legacy = isObject(m) && m.outcome === "drained" && m.materialization !== MATERIALIZATION_VERSION;
        } catch {
          // Unreadable: left as it is (already_drained), never revisited on a guess; the verifier reports the stage.
          legacy = false;
        }
        if (legacy) {
          group.markers.delete(key);
          summary.rematerialize_revisited++;
        }
      }
    }
    // Only stages SQL acknowledged (0005 step 0b) are candidates; nothing else is even read.
    // Read every candidate, then decide per claim token (GC replacement detection).
    const reads = new Map<string, Read>();
    // Re-read (at most every AUTHORITY_TTL_MS): deleting the org's or the global marker stops the run's writes.
    const authority = opts.dryRun ? group.authority : await currentAuthority(parseStagedKey(group.lastKey.replace(/\.(drained|accepted|superseded)\.json$/, ""))!.orgId);
    const candidate = (key: string) => !group.markers.has(key) && group.exportComplete && group.accepted.has(key) && !group.superseded.has(key) && (opts.dryRun || authority === "ok");
    for (const key of group.staged) {
      if (!candidate(key)) continue;
      try {
        reads.set(key, await readStagedObject(stagedReads, key, parseStagedKey(key)!, opts.decompress));
      } catch (error) {
        // A storage failure (not a content verdict): left for a rerun.
        reads.set(key, { kind: "internal_error", error });
      }
    }
    for (const key of group.staged) {
      if (group.markers.has(key)) {
        note("already_drained");
        continue;
      }
      if (!group.exportComplete) {
        note("stage_export_missing");
        continue;
      }
      // --execute writes only for an org admission itself would admit (the dry run still classifies, and reports
      // the org in orgs_without_authority).
      if (!opts.dryRun && authority !== "ok") {
        note(authorityOutcome(authority));
        continue;
      }
      if (!group.accepted.has(key)) {
        note("stage_unacknowledged");
        continue;
      }
      // The export found this stage no longer a candidate after it had written a sidecar: never written, never read.
      if (group.superseded.has(key)) {
        // Not read, so no header names its user: a hold entry for it is pruned by the user's next batch (liveHold).
        note("stage_superseded");
        continue;
      }
      const read = reads.get(key)!;
      if (read.kind !== "live") {
        // An undrainable object has no header to name its user: a hold entry naming it is pruned by the user's
        // next batch (liveHold).
        if (read.kind === "internal_error") countInternalErrorCause(summary, "read", read.error);
        note(read.kind);
        continue;
      }
      // A buffered-GC replacement keeps the batch digest and claim token under a new content hash. More
      // than one live (or drained, or unreadable just now) object for one claim means a GC swap was
      // interrupted: never guess.
      const claim32 = parseStagedKey(key)!.claim32;
      // Among ACCEPTED stages only: SQL names one current stage per batch, so a replaced original is not a peer.
      const peers = group.staged.filter((k) => k !== key && group.accepted.has(k) && parseStagedKey(k)!.claim32 === claim32 && (group.markers.has(k) || reads.get(k)?.kind === "live" || reads.get(k)?.kind === "internal_error"));
      if (peers.length) {
        // A peer unreadable just now may read cleanly on a rerun: only then is this left for one.
        if (peers.some((k) => reads.get(k)?.kind === "internal_error")) {
          note("ambiguous_replacement", false);
          continue;
        }
        // Never drained: a hold entry for it (an earlier run's partial write) would hold its user for good.
        const h = read.decoded.header;
        try {
          if (!(await releaseHeld({ orgId: h.org_id, workspaceId: h.workspace_id, userId: h.user_id }, key))) {
            note("hold_failed");
            continue;
          }
        } catch (error) {
          countInternalErrorCause(summary, "hold_release", error);
          note("internal_error");
          continue;
        }
        note("ambiguous_replacement");
        continue;
      }
      // The sidecar must name these exact bytes (the export copied SQL's stage_sha256), carry SQL's verdict that the
      // stage is live, and keep lines that exist in this object.
      let marker: AcceptedMarker;
      try {
        const got = await readText(sidecarReads, key + ACCEPTED_SUFFIX, ACCEPTED_MAX_BYTES);
        const parsed = got ? parseAcceptedMarker(got.text) : null;
        const groups = read.decoded.groups;
        const refusal: ObjectOutcome | null = !parsed || parsed.stage_sha256 !== read.decoded.sha256 ? "accepted_mismatch"
          : !parsed.live ? "stage_not_live"
          : parsed.kept.length !== groups.length || parsed.kept.some((ls, g) => ls.some((j) => j >= groups[g]!.lines.length)) ? "accepted_mismatch"
          : null;
        if (refusal) {
          // Never drained under this export generation: release any hold entry for it first. A re-export that changes
          // the verdict starts a new generation and the batch drains then, but with its hold released it no longer
          // orders the user's later batches: those may drain first (the same trade-off as other terminal refusals).
          const h = read.decoded.header;
          note((await releaseHeld({ orgId: h.org_id, workspaceId: h.workspace_id, userId: h.user_id }, key)) ? refusal : "hold_failed");
          continue;
        }
        marker = parsed!;
      } catch (error) {
        countInternalErrorCause(summary, "accepted_read", error);
        note("internal_error");
        continue;
      }
      try {
        note(await drainOne(key, read.decoded, marker));
      } catch (error) {
        countInternalErrorCause(summary, "drain", error);
        note("internal_error");
      }
    }
    return terminal;
  }

  /**
   * Remove `key` from its user's hold, if it is there, before the batch ends for good without draining. True when it
   * is no longer held (a dry run writes nothing and reports true); false, counted in hold_failures, when the release
   * failed: the batch is then left for a rerun, never marked.
   */
  async function releaseHeld(t: LedgerTenant, key: string): Promise<boolean> {
    if (opts.dryRun) return true;
    const hold = await readHold(t, true);
    if (hold === null || (hold !== "invalid" && !hold.keys.includes(key))) return true;
    try {
      await editHold(t, (ks) => ks.filter((k) => k !== key));
    } catch {
      summary.hold_failures++;
      return false;
    }
    intents.delete(key);
    return true;
  }

  async function drainOne(key: string, { header, groups, sha256 }: Decoded, verdict: AcceptedMarker): Promise<ObjectOutcome> {
    const tenant: LedgerTenant = { orgId: header.org_id, workspaceId: header.workspace_id, userId: header.user_id };
    const origin = header.origin_id;
    const receivedMs = Date.parse(header.received_at);
    const uk = userKeyOf(tenant);
    if (stoppedUsers.has(uk)) return "user_stopped";
    // An unreadable hold fails closed; a held user writes only its held batches until they drain.
    if (heldBack(await liveHold(tenant, key), key)) return "user_hold";
    let keys: ReturnType<DrainLedger["keysFor"]>;
    let read: FenceRead;
    try {
      keys = ledger.keysFor(tenant);
      read = await ledger.readFence(keys.fence);
    } catch {
      return "fence_unreadable";
    }
    // 0005 step 0: a user without a backfilled fence may have deletions recorded only in SQL.
    let fence: FenceDoc;
    if (read.state === "absent") {
      if (!(opts.dryRun && opts.assumeEmptyFence)) return "fence_absent";
      summary.fence_assumed_empty++;
      fence = newFence(); // a classification view only: never written
    } else fence = read.fence;
    let journal: JournalState | null;
    try {
      journal = await ledger.readJournal(tenant);
    } catch {
      return "journal_unreadable";
    }
    if (journal && (journal.pending > 0 || journal.ambiguous > 0)) return "privacy_control_open";
    const counts = { candidate: 0, written: 0, fenced: 0, stale: 0, already_stored: 0, materialized: 0, revision_conflict: 0, not_kept: 0 };
    // The fence must be exactly as the export saw it when it took SQL's verdict (finding 1): the same fence object, no
    // reset begun or finished since, and every kept session at the same epoch. Anything else needs a fresh export.
    const vf = verdict.fence;
    // The export saw no fence: a fence since then means a fresh export (only the dry run's assume-empty view gets past).
    if (vf === null ? read.state === "present" : fence.instance !== vf.instance || fence.resets !== vf.resets || fence.resetsCompleted !== vf.resetsCompleted)
      return "fence_moved_since_export";
    // Only the lines SQL keeps (finding 2); kept sessions must all be at the export's epoch.
    groups = groups.map((g, gi) => {
      const keep = new Set(verdict.kept[gi]);
      const lines: string[] = [], meta: LineMeta[] = [];
      g.lines.forEach((l, j) => {
        if (keep.has(j)) { lines.push(l); meta.push(g.meta![j]!); }
        else counts.not_kept++;
      });
      return { ...g, lines, meta };
    }).filter((g) => g.lines.length > 0);
    if (vf) for (const g of groups) for (const m of g.meta!) {
      if (m[3] === null) continue;
      const sk = sessionKeyHash(m[2], m[3]);
      if (!Object.hasOwn(vf.epochs, sk) || vf.epochs[sk] !== fenceEpoch(fence, origin, sk)) return "fence_moved_since_export";
    }
    // ledger-s3 resetsCompleted: a reset begun but not finished is still applying its tombstones (a claim
    // finishes it). Writing now could republish a session it is about to tombstone: skip, unmarked.
    // As admission's claim (ledger-s3 hasPendingReset): an ordered reset SQL has not decided yet refuses the user.
    if (hasPendingReset(fence)) return "control_pending";
    if (fence.resetsCompleted < fence.resets) return "reset_in_flight";
    if (fence.resets > 0) {
      // ledger-s3 `lastResetAtMs`: 0 means no reset time was recorded (it only ever rises).
      if (fence.lastResetAtMs === 0) return "reset_undeterminable";
      if (receivedMs <= fence.lastResetAtMs - resetMarginMs) {
        // The reset supersedes the batch, including anything an earlier partial run wrote of it (its sessions
        // were registered as owned first, so the reset reaches them). Release its hold entry, THEN mark it.
        if (!opts.dryRun && !(await releaseHeld(tenant, key))) return "hold_failed";
        if (!opts.dryRun) {
          const marked = await putMarker(key, sha256, "pre_reset", counts, 0);
          if (marked !== "ok") return marked === "foreign" ? "marker_foreign" : "marker_failed";
        }
        return "pre_reset";
      }
      // Too close to the reset to order across two clocks: never written, never marked, reported.
      if (receivedMs < fence.lastResetAtMs + resetMarginMs) return "reset_margin";
    }
    type Kept = { group: Group; lines: string[]; meta: LineMeta[] };
    const kept: Kept[] = [];
    /** Deleted sessions this batch carries: an earlier partial run may have written them (re-armed below). */
    const fencedSessions = new Map<string, [source: string, sessionId: string]>();
    for (const g of groups) {
      const k: Kept = { group: g, lines: [], meta: [] };
      g.lines.forEach((line, i) => {
        counts.candidate++;
        const m = g.meta![i]!;
        // As admission (ledger-s3 isDeletedForAdmission): tombstoned, or named by a PENDING ordered disable.
        if (m[3] !== null && isDeletedForAdmission(fence, origin, m[2], m[3])) {
          counts.fenced++;
          fencedSessions.set(JSON.stringify([m[2], m[3]]), [m[2], m[3]]);
        } else {
          k.lines.push(line);
          k.meta.push(m);
        }
      });
      if (k.lines.length) kept.push(k);
    }

    // The revision index is per (origin, record id) in 4096 shards (ledger-s3): lock the shards this batch touches.
    // It is complete only once the org's marker records revisionLayout "4096" (the reshard verified), which
    // orgAuthority below requires, so a record indexed only in the superseded 64-shard layout is never judged new.
    const recordOf = (line: string) => JSON.parse(line) as { record_id: string; revision: string };
    const shardKeys = new Set<string>();
    for (const k of kept) for (const line of k.lines) shardKeys.add(keys.revisions(origin, recordOf(line).record_id));
    const release = await locks.acquire([...shardKeys]);
    try {
      // Again under the shard lock: a batch queued behind one that failed (or held the user) meanwhile stops here.
      // The hold is re-read from storage, not the cache.
      if (stoppedUsers.has(uk)) return "user_stopped";
      const hold = await liveHold(tenant, key, true);
      if (heldBack(hold, key)) return "user_hold";
      /** This batch is an entry of a hold from an earlier run: it re-derives its index entries, then releases it. */
      const heldEarlier = hold !== "invalid" && hold !== null && hold.keys.includes(key) && !intents.has(key);
      const shards = new Map<string, Record<string, IndexEntry>>();
      try {
        for (const sk of shardKeys) {
          const doc = (await ledger.readIndex(sk))?.doc;
          if (doc && doc.originId !== origin) return "index_unreadable";
          shards.set(sk, doc?.records ?? {});
        }
      } catch {
        return "index_unreadable";
      }
      // Materialization: an equal stored revision with this line's digest is NOT proof of canonical bytes. The FULL
      // indexes every owned lazy slot as [revision, null revision id, digest] (upload-fence-backfill.ts: SQL's buffered
      // acceptance), and for a buffered org its line exists only in this backlog: such a line is always written (a
      // replay is a no-op under the manifest's batch-digest dedupe, counted already_stored below), with no canonical
      // read on this hot path. A full entry (revision id set: an admission's commit, or ingest_record_revisions) is
      // trusted only when the session's canonical manifest holds the exact line, so only those groups are read.
      const canonical = new Map<Kept, CanonicalLine[] | null>();
      try {
        for (const k of kept) {
          const indexEqual = k.lines.some((line, i) => {
            const r = recordOf(line);
            const shard = shards.get(keys.revisions(origin, r.record_id))!;
            const e = Object.hasOwn(shard, r.record_id) ? shard[r.record_id] : undefined;
            return !!e && e[1] !== null && !entryForgotten(fence, origin, e) && Number(r.revision) === e[0] && e[2] === k.meta[i]![1];
          });
          if (indexEqual) canonical.set(k, await readCanonicalSession(store, {
            keyRoot: opts.keyRoot, orgId: header.org_id, workspaceId: header.workspace_id,
            machineId: liveMachineId(header.workspace_id, origin, header.user_id), source: k.group.source, sessionId: k.group.sessionId,
          }, opts.decompress));
        }
      } catch {
        return "canonical_unreadable";
      }
      const toWrite: Group[] = [];
      /** Materialized lines per staged group, so a replayed group's lines count as already_stored. */
      const materializedIn = new Map<Group, number>();
      const writtenFrom = new Map<Group, Group>();
      const matKeys = new Map<Group, string[]>();
      const matLines = new Map<Group, string[]>();
      const entries = new Map<string, IndexEntryInput[]>();
      const inBatch = new Map<string, [number, string]>();
      const writtenSessions = new Map<string, [string, string]>();
      for (const k of kept) {
        const lines: string[] = [];
        const meta: LineMeta[] = [];
        k.lines.forEach((line, i) => {
          const m = k.meta[i]!;
          const r = recordOf(line);
          const revision = Number(r.revision);
          const sk = keys.revisions(origin, r.record_id);
          const shard = shards.get(sk)!;
          const e = Object.hasOwn(shard, r.record_id) ? shard[r.record_id] : undefined;
          // As the claim (ledger-s3 judge): an entry the fence has forgotten counts as absent; an equal or
          // higher stored revision is stale. Split only for the counts.
          const stored = e && !entryForgotten(fence, origin, e) ? e : undefined;
          const seen = inBatch.get(r.record_id);
          if (stored && revision < stored[0]) counts.stale++;
          // A revision-only stored entry (#587: SQL's seeded records and lazy slots) has no digest to compare: stale.
          else if (stored && revision === stored[0] && stored[2] === null) counts.stale++;
          else if (stored && revision === stored[0] && stored[2] !== m[1]) counts.revision_conflict++;
          // An in-batch repeat of a line already taken (same digest: stored[2] === m[1] here), or a full entry whose exact
          // line the canonical session holds.
          else if (stored && revision === stored[0] && ((seen && revision === seen[0]) || materializedThisRun.has(JSON.stringify([sk, r.record_id, revision, m[1]])) ||
              (stored[1] !== null && canonicalHolds(canonical.get(k) ?? null, line)))) counts.already_stored++;
          else if (stored && revision === stored[0]) {
            // Index-equal, not canonical: write the line. The index already holds this entry (a merge would keep it).
            counts.materialized++;
            materializedIn.set(k.group, (materializedIn.get(k.group) ?? 0) + 1);
            matKeys.set(k.group, [...(matKeys.get(k.group) ?? []), JSON.stringify([sk, r.record_id, revision, m[1]])]);
            matLines.set(k.group, [...(matLines.get(k.group) ?? []), line]);
            inBatch.set(r.record_id, [revision, m[1]]);
            if (m[3] !== null) writtenSessions.set(JSON.stringify([m[2], m[3]]), [m[2], m[3]]);
            lines.push(fitLine(line));
            meta.push(m);
          } else if (seen && revision === seen[0] && seen[1] !== m[1]) counts.revision_conflict++;
          else {
            inBatch.set(r.record_id, [revision, m[1]]);
            // Stamped with this read's generation, as a commit stamps its claim's.
            const [sessionKey, epoch, resets] = recordGeneration(fence, origin, m[2], m[3]);
            entries.set(sk, [...(entries.get(sk) ?? []), { recordId: r.record_id, revision, revisionId: m[0], digest: m[1], sessionKey, epoch, resets }]);
            if (m[3] !== null) writtenSessions.set(JSON.stringify([m[2], m[3]]), [m[2], m[3]]);
            lines.push(fitLine(line));
            meta.push(m);
          }
        });
        if (lines.length) {
          const out = { source: k.group.source, sessionId: k.group.sessionId, lines, meta };
          writtenFrom.set(out, k.group);
          toWrite.push(out);
        }
      }
      counts.written = toWrite.reduce((n, g) => n + g.lines.length, 0);

      if (opts.dryRun) {
        addCounts(counts, toWrite.length);
        return "would_drain";
      }
      const snapshot = { instance: fence.instance, version: fence.version, resets: fence.resets, resetsCompleted: fence.resetsCompleted };
      const machine = liveMachineId(header.workspace_id, origin, header.user_id);
      /** A failure after the canonical write began: stop the user for the run, hold the batch, re-arm (finding 4). */
      const partial = async (outcome: ObjectOutcome): Promise<ObjectOutcome> => {
        stoppedUsers.add(uk);
        // The intent is on storage already: from now on it holds the user's other batches (this run and later).
        intents.delete(key);
        try {
          for (const [s, id] of writtenSessions.values()) {
            await ledger.writeRearm(keys.rearm(origin, s, id), { originId: origin, source: s, sessionId: id, machineId: machine, workspaceId: header.workspace_id });
            summary.rearmed++;
          }
        } catch { /* best effort: the hold below is what protects the index */ }
        try {
          // Normally a no-op: the intent was written before the first canonical byte.
          await editHold(tenant, (ks) => (ks.includes(key) ? ks : [...ks, key]));
        } catch {
          summary.hold_failures++;
        }
        return outcome;
      };
      if (!leaseOk()) return "lock_lost";
      const epochOf = (f: FenceDoc, s: string, id: string) => fenceEpoch(f, origin, sessionKeyHash(s, id));
      // Ownership (ingest_session_ownership) BEFORE any canonical write, as the claim: a reset that begins after
      // this lists these sessions. Then the fence again: if it moved, leave the batch for a rerun.
      if (writtenSessions.size) {
        try {
          for (const [s, id] of writtenSessions.values()) {
            const [, epoch, resets] = recordGeneration(fence, origin, s, id);
            // The writer machine, as admission stamps it: the re-arm sweeper binds a marker to it.
            await ledger.registerOwner(keys.owner(origin, s, id), { v: 1, originId: origin, source: s, sessionId: id, epoch, resets, machineId: machine });
          }
          const again = await ledger.readFence(keys.fence);
          if (again.state !== "present" || again.fence.instance !== snapshot.instance || again.fence.version !== snapshot.version) return "fence_moved";
        } catch {
          return "fence_recheck_failed";
        }
      }
      let machineId = machine;
      // The authority (cached at most AUTHORITY_TTL_MS) and the lease, once more right before the first canonical byte.
      {
        const authority = await currentAuthority(header.org_id);
        if (authority !== "ok") return authorityOutcome(authority);
      }
      if (!leaseOk()) return "lock_lost";
      if (toWrite.length) {
        // The hold intent, BEFORE the first canonical byte: without it on storage, nothing of the batch is written.
        if (!heldEarlier) {
          try {
            await editHold(tenant, (ks) => (ks.includes(key) ? ks : [...ks, key]));
          } catch {
            // Possibly written anyway (an ambiguous put): then it holds the user until this batch drains. Fail closed.
            summary.hold_failures++;
            return "hold_failed";
          }
          intents.add(key);
        }
        const batch = { orgId: header.org_id, workspaceId: header.workspace_id, originId: origin, userId: header.user_id, batchDigest: header.batch_digest };
        try {
          // One session group at a time, the lease re-checked between them (and before every put, by `store`).
          for (const g of toWrite) {
            if (!leaseOk()) return partial("lock_lost");
            const res = await writeGroups(target, batch, [g], new Date(receivedMs));
            machineId = res.machineId;
            const from = writtenFrom.get(g)!;
            const replayed = materializedIn.get(from) ?? 0;
            const deduped = !!res.manifests[0] && !res.manifests[0].written;
            // A replay (the manifest already names this batch digest) proves nothing about the bytes: a dedupe entry can
            // outlive its chunk. So does a recovery run. Read the materialized lines back through the canonical reader
            // before anything records success; any line not held, or an unreadable session, leaves the batch unmarked.
            if (replayed > 0 && (deduped || opts.rematerialize)) {
              let held = false;
              try {
                const back = await readCanonicalSession(store, {
                  keyRoot: opts.keyRoot, orgId: header.org_id, workspaceId: header.workspace_id, machineId: res.machineId, source: g.source, sessionId: g.sessionId,
                }, opts.decompress);
                held = (matLines.get(from) ?? []).every((l) => canonicalHolds(back, l));
              } catch {
                held = false;
              }
              if (!held) return partial("materialization_unverified");
            }
            for (const mk of matKeys.get(from) ?? []) materializedThisRun.add(mk);
            // The session already held this batch (manifest replay dedupe) and its bytes read back: already stored.
            if (deduped && replayed > 0) {
              counts.materialized -= replayed;
              counts.already_stored += replayed;
              counts.written -= replayed;
            }
          }
        } catch (error) {
          if (error instanceof DrainLockError) return partial("lock_lost");
          const code = error instanceof IngestWriteError ? error.code : "storage";
          summary.write_failures[code] = (summary.write_failures[code] ?? 0) + 1;
          // Some groups may have landed: their records have no index entries until this batch drains.
          return partial("write_failed");
        }
      }
      // The commit (ledger-s3 commit): read the fence, re-arm what it reached BEFORE any index merge, then merge
      // the rest stamped with the first read's generation; mergeIndex drops what the latest fence forgot.
      let after: FenceDoc;
      const fencedNow = new Set<string>();
      if (!leaseOk()) return partial("lock_lost");
      try {
        const now = await ledger.readFence(keys.fence);
        const journalAfter = await ledger.readJournal(tenant);
        after = now.state === "present" ? now.fence : newFence();
        const same = now.state === "present" && now.fence.instance === snapshot.instance && now.fence.version === snapshot.version;
        const journalMoved = (journalAfter?.seq ?? 0) !== (journal?.seq ?? 0) || (journalAfter?.pending ?? 0) > 0 || (journalAfter?.ambiguous ?? 0) > 0;
        const rearm = new Map(fencedSessions);
        for (const [pk, [s, id]] of writtenSessions) {
          const reached = journalMoved || hasPendingReset(after) || (!same && (now.state !== "present" || isDeletedForAdmission(after, origin, s, id) || after.resets !== snapshot.resets || after.resetsCompleted !== snapshot.resetsCompleted || epochOf(after, s, id) !== epochOf(fence, s, id)));
          if (reached) {
            rearm.set(pk, [s, id]);
            fencedNow.add(pk);
          }
        }
        for (const [s, id] of rearm.values()) {
          // As admission's commit: the marker (with the raw workspace id), then the stub binding its machine.
          await ledger.writeRearm(keys.rearm(origin, s, id), { originId: origin, source: s, sessionId: id, machineId, workspaceId: header.workspace_id });
          const [, epoch, resets] = recordGeneration(fence, origin, s, id);
          await ledger.registerOwner(keys.owner(origin, s, id), { v: 1, originId: origin, source: s, sessionId: id, epoch, resets, machineId });
          summary.rearmed++;
        }
      } catch (error) {
        return partial(error instanceof DrainLockError ? "lock_lost" : "fence_recheck_failed");
      }
      if (!leaseOk()) return partial("lock_lost");
      try {
        for (const [sk, list] of entries) {
          const keep = list.filter((e) => e.sessionKey === null || ![...fencedNow].some((pk) => { const [s, id] = JSON.parse(pk) as [string, string]; return sessionKeyHash(s, id) === e.sessionKey; }));
          if (keep.length) await ledger.mergeIndex(sk, after, origin, keep);
        }
      } catch (error) {
        return partial(error instanceof DrainLockError ? "lock_lost" : "index_merge_failed");
      }
      // Written and merged. A lost lease leaves the intent: the next run re-derives (a no-op) and releases it.
      if (!leaseOk()) {
        intents.delete(key);
        return "lock_lost";
      }
      // This batch's index entries are in: release its hold entry (an intent, or an earlier run's), THEN mark it, so a
      // marked batch never leaves an entry no run would revisit. A failed release leaves the batch unmarked.
      if (intents.has(key) || heldEarlier) {
        try {
          await editHold(tenant, (ks) => ks.filter((k) => k !== key));
        } catch {
          intents.delete(key);
          summary.hold_failures++;
          return "hold_failed";
        }
        intents.delete(key);
      }
      const marked = await putMarker(key, sha256, "drained", counts, toWrite.length, lease?.token);
      if (marked === "failed") return "marker_failed";
      if (marked === "foreign") {
        // Another writer finalized this stage first (e.g. an erase pre-created its marker): it is NOT drained. What this
        // run wrote is re-armed for the eraser; under W2 readers never serve it without this run's own marker.
        try {
          for (const [s, id] of writtenSessions.values()) {
            await ledger.writeRearm(keys.rearm(origin, s, id), { originId: origin, source: s, sessionId: id, machineId, workspaceId: header.workspace_id });
            summary.rearmed++;
          }
        } catch {
          return "marker_failed"; // left for a rerun, which reads the foreign marker again and re-arms
        }
        return "marker_foreign";
      }
      addCounts(counts, toWrite.length);
      return "drained";
    } finally {
      release();
    }
  }

  function addCounts(c: DrainSummary["lines"], sessions: number) {
    for (const k of Object.keys(c) as (keyof DrainSummary["lines"])[]) summary.lines[k] += c[k];
    summary.sessions_written += sessions;
  }

  /**
   * The create-only marker. "ok" only when the stored marker is this outcome for these exact bytes (written now, or by
   * an earlier run of the same stage whose ACK was lost); "foreign" when it holds anything else (another outcome, such
   * as an erase's, another digest, or an unreadable body); "failed" when neither could be established.
   */
  async function putMarker(key: string, sha256: string, outcome: "drained" | "pre_reset", counts: DrainSummary["lines"], sessions: number, token?: number): Promise<"ok" | "foreign" | "failed"> {
    const at = (opts.now ?? (() => new Date()))().toISOString();
    const body = encoder.encode(JSON.stringify({ v: 1, kind: "buffered-drained", outcome, at, staged_sha256: sha256, sessions_written: sessions, lines: counts, materialization: MATERIALIZATION_VERSION, ...(token !== undefined ? { lease_token: token } : {}) }));
    try {
      await store.put(objectKey(key + DRAINED_SUFFIX), body, { ifNoneMatch: true, contentType: "application/json" });
      return "ok";
    } catch (error) {
      if (!isObjectStoreError(error, "already_exists") && !isObjectStoreError(error, "precondition_failed")) return "failed";
    }
    try {
      const got = await readText(store, key + DRAINED_SUFFIX, 64 * 1024);
      if (!got) return "failed";
      let m: unknown;
      try {
        m = JSON.parse(got.text);
      } catch {
        return "foreign";
      }
      return isObject(m) && m.kind === "buffered-drained" && m.outcome === outcome && m.staged_sha256 === sha256 ? "ok" : "foreign";
    } catch {
      return "failed";
    }
  }
}
