/**
 * W2 (docs/design/org-bridge-gate.md, sections 1-3): the SQL visibility decision for an enrolled org's canonical
 * effects, as the drain and readers consume it. Code only. The authority is SQL. Its functions (`publish`, `verdict`)
 * live in a schema this module is given: in tests that is the test-only stand-in `cutover_proof`
 * (__tests__/cutover-visibility-standin.ts). The production schema and its migration slot are not built (no
 * migration, grant or apply here).
 *
 * An effect is one (stage, session) write: exactly one canonical chunk, so its identity for readers is the chunk key
 * it wrote (design F2), never the manifest's bounded batch index. Publication happens under the org hold key
 * EXCLUSIVE with the publish snapshot recorded. Revocation is any erasure-history row committed after that snapshot
 * (org-scoped while 062340 records no session: option (i), fail closed).
 *
 * The reader serves a chunk only when its effect is `visible`, checked before and after the IO. Anything else, including
 * an enrollment-baseline chunk (design 2a: no revocation coverage yet), makes the session `incomplete`: never a subset
 * fold. Direct committed batches under the bridge stamp (design 2c) are not covered here. This gate is in addition to
 * the existing operator-fence and tombstone checks of every serving path, never instead of them.
 */
import { createHash } from "node:crypto";
import { chunkKeys, isObjectStoreError, objectKey, parseManifest, readAll, type ObjectStore } from "../shared/vendor.ts";
import { layoutComponent } from "../shared/layout-component.ts";
import { CanonicalReadError, type CanonicalLine, type CanonicalSessionRef } from "./drain-materialization.ts";
import { DRAINED_SUFFIX, parseStagedKey, readLiveStaged, type SettledEffect } from "./buffered-drain.ts";
import { s3LedgerObjects, sessionKeyHash } from "./ledger-s3.ts";
import type { LedgerTenant } from "./ledger.ts";
import { liveMachineId } from "./writer.ts";

export type PublishAnswer = "visible" | "refused_erased" | "refused_released" | "refused_token" | "refused_generation";
export type Verdict = "visible" | "revoked" | "absent";

/** One (stage, session) effect. `chunkKey` is its reader identity. */
export interface Effect { org: string; kind: "drain" | "direct"; chunkKey: string; sessionKey: string }

export interface CutoverVisibility {
  /**
   * The EXCLUSIVE-key publish, one effect. Idempotent: a published effect answers `visible` again. `bound` overrides
   * the configured export snapshot (the reconciler publishes with a fresh one).
   */
  publish(e: Effect, opts?: { bound?: string }): Promise<PublishAnswer>;
  /** Batched verdict for one read scope, keyed by chunk key. */
  verdict(org: string, effects: { kind: "drain" | "direct"; chunkKey: string; sessionKey: string }[]): Promise<Map<string, Verdict>>;
}

export interface VisibilitySql {
  query(sql: string, params?: unknown[]): Promise<{ rows: Record<string, unknown>[] }>;
}

const SCHEMA = /^[a-z_][a-z0-9_]{0,62}$/;
const PUBLISH_ANSWERS: ReadonlySet<string> = new Set(["visible", "refused_erased", "refused_released", "refused_token", "refused_generation"]);
const VERDICTS: ReadonlySet<string> = new Set(["visible", "revoked", "absent"]);

/**
 * The SQL authority. `bound` is the export's snapshot (pg_snapshot text): erasure-history rows not visible in it
 * refuse a publish. Each publish is its own READ COMMITTED transaction (the function checks the isolation), and the
 * connection must be dedicated to this use (BEGIN/COMMIT pass through). An answer outside the closed sets throws.
 */
export function sqlCutoverVisibility(sql: VisibilitySql, opts: { schema: string; bound: string }): CutoverVisibility {
  if (!SCHEMA.test(opts.schema)) throw new Error("cutover_visibility_schema_invalid");
  const s = opts.schema;
  return {
    async publish(e, o) {
      await sql.query("BEGIN ISOLATION LEVEL READ COMMITTED");
      try {
        const r = String((await sql.query(`SELECT ${s}.publish($1, $2, $3, $4, $5::pg_snapshot) AS r`, [e.org, e.kind, e.chunkKey, e.sessionKey, o?.bound ?? opts.bound])).rows[0]?.r);
        await sql.query("COMMIT");
        if (!PUBLISH_ANSWERS.has(r)) throw new Error("cutover_visibility_answer_invalid");
        return r as PublishAnswer;
      } catch (error) {
        await sql.query("ROLLBACK").catch(() => {});
        throw error;
      }
    },
    async verdict(org, effects) {
      const out = new Map<string, Verdict>();
      for (const e of effects) {
        const r = String((await sql.query(`SELECT ${s}.verdict($1, $2, $3, $4) AS r`, [org, e.kind, e.chunkKey, e.sessionKey])).rows[0]?.r);
        if (!VERDICTS.has(r)) throw new Error("cutover_visibility_answer_invalid");
        out.set(e.chunkKey, r as Verdict);
      }
      return out;
    },
  };
}

export type GatedRead = { state: "served"; lines: CanonicalLine[] } | { state: "none" } | { state: "incomplete" };

/**
 * The W2 reader for one session of an enrolled org: every chunk must be `visible` (or in `baseline`) before the IO
 * and still after it. Fails closed on any unreadable object (throws), like readCanonicalSession.
 */
export async function readVisibleCanonicalSession(
  store: ObjectStore,
  ref: CanonicalSessionRef,
  decompress: (bytes: Uint8Array) => Uint8Array,
  vis: CutoverVisibility,
  opts: { sessionKey: string },
): Promise<GatedRead> {
  const prefix = `${ref.keyRoot}/${ref.orgId}`;
  const pointerKey = `${prefix}/live-sessions/v1/ws=${layoutComponent(ref.workspaceId)}/m=${ref.machineId}/h=${layoutComponent(ref.source)}/s=${layoutComponent(ref.sessionId)}.json`;
  const text = async (key: string) => {
    try {
      return new TextDecoder("utf-8", { fatal: true }).decode(await readAll((await store.getObject(objectKey(key))).body));
    } catch (error) {
      if (isObjectStoreError(error, "not_found")) return null;
      throw error;
    }
  };
  const pointer = await text(pointerKey);
  if (pointer === null) return { state: "none" };
  let manifestKey: string;
  try {
    manifestKey = (JSON.parse(pointer) as { manifest_key: string }).manifest_key;
    if (typeof manifestKey !== "string") throw new Error();
  } catch {
    throw new CanonicalReadError("pointer_invalid");
  }
  const body = await text(manifestKey);
  if (body === null) return { state: "none" };
  const manifest = await parseManifest(body, manifestKey).catch(() => { throw new CanonicalReadError("manifest_invalid"); });
  const chunks = chunkKeys(manifest, { prefix }).map(({ entry, key }) => ({ entry, key: String(key) }));
  // No exemptions: an enrollment-baseline chunk (design 2a) has no effect row, so it is not visible here either. It is
  // served only once the design gives baseline chunks revocation coverage, and even then never instead of the existing
  // operator-fence and tombstone checks: this gate adds to those, never replaces them.
  const gated = chunks;
  const allVisible = async () => {
    if (!gated.length) return true;
    const v = await vis.verdict(ref.orgId, gated.map((c) => ({ kind: "drain" as const, chunkKey: c.key, sessionKey: opts.sessionKey })));
    return gated.every((c) => v.get(c.key) === "visible");
  };
  if (!(await allVisible())) return { state: "incomplete" };
  const lines: CanonicalLine[] = [];
  for (const c of chunks) {
    const stored = await readAll((await store.getObject(objectKey(c.key))).body).catch((error) => {
      throw isObjectStoreError(error, "not_found") ? new CanonicalReadError("chunk_missing") : error;
    });
    if (stored.byteLength !== c.entry.stored_bytes || createHash("sha256").update(stored).digest("hex") !== c.entry.stored_sha256)
      throw new CanonicalReadError("chunk_digest_mismatch");
    let raw: string;
    try {
      raw = new TextDecoder("utf-8", { fatal: true }).decode(decompress(stored));
    } catch {
      throw new CanonicalReadError("chunk_invalid");
    }
    for (const l of raw.split("\n")) {
      if (!l) continue;
      let r: { origin_id: string; record_id: string; revision: string; operation: string };
      try {
        r = JSON.parse(l) as typeof r;
      } catch {
        throw new CanonicalReadError("chunk_invalid");
      }
      lines.push({ text: l, originId: r.origin_id, recordId: r.record_id, revision: Number(r.revision), operation: r.operation });
    }
  }
  // After the IO: an erase that committed during it revokes, and the read is refused (never served stale).
  if (!(await allVisible())) return { state: "incomplete" };
  return { state: "served", lines };
}

// ---- settled stages: the erasure replay's re-arm, and reconciliation of uncovered sessions ----

export interface SettledStage {
  stageKey: string;
  tenant: LedgerTenant;
  originId: string;
  effects: Record<string, SettledEffect>;
}

/** Every stage of `orgId` whose drain marker is a valid `settled` one over the staged bytes it names. */
export async function settledStages(store: ObjectStore, keyRoot: string, orgId: string, decompress: (b: Uint8Array) => Uint8Array): Promise<SettledStage[]> {
  const out: SettledStage[] = [];
  let cursor: string | undefined;
  const keys: string[] = [];
  do {
    const page = await store.list(objectKey(`${keyRoot}/${orgId}/buffered-batches/v1`), cursor);
    keys.push(...page.items.map((i) => String(i.key)));
    cursor = page.nextCursor;
  } while (cursor);
  for (const k of keys) {
    if (!k.endsWith(DRAINED_SUFFIX)) continue;
    const stageKey = k.slice(0, -DRAINED_SUFFIX.length);
    if (parseStagedKey(stageKey)?.orgId !== orgId) continue;
    let m: { kind?: unknown; outcome?: unknown; staged_sha256?: unknown; effects?: unknown };
    try {
      m = JSON.parse(new TextDecoder().decode(await readAll((await store.getObject(objectKey(k))).body)));
    } catch {
      continue;
    }
    if (m.kind !== "buffered-drained" || m.outcome !== "settled" || !m.effects || typeof m.effects !== "object") continue;
    const staged = await readLiveStaged(store, stageKey, decompress);
    if (!staged || staged.sha256 !== m.staged_sha256) continue;
    out.push({ stageKey, tenant: { orgId: staged.header.org_id, workspaceId: staged.header.workspace_id, userId: staged.header.user_id }, originId: staged.header.origin_id,
      effects: m.effects as Record<string, SettledEffect> });
  }
  return out;
}

/**
 * The bridge's erasure replay, after it has applied the hold's erasures to the S3 fence: re-arm every refused effect
 * of every settled stage of the org, with a fresh marker time, so the re-arm sweeper processes it again against the
 * fence as it now is (ledger-s3 writeRearm: a later atMs is a new marker hash). The drain's own re-arm, written before
 * the fence knew of a SQL-only erase, was consumed as `superseded`; this one finds the deletion and erases the bytes.
 * Sessions the fence does not delete are superseded again, unharmed. Returns the number of re-arms written.
 */
export async function replaySettledRearms(store: ObjectStore, keyRoot: string, orgId: string, decompress: (b: Uint8Array) => Uint8Array): Promise<number> {
  const io = s3LedgerObjects(store, keyRoot);
  let n = 0;
  for (const st of await settledStages(store, keyRoot, orgId, decompress)) {
    const keys = io.keysFor(st.tenant);
    const machineId = liveMachineId(st.tenant.workspaceId, st.originId, st.tenant.userId);
    for (const e of Object.values(st.effects)) {
      if (e.answer === "visible") continue;
      await io.writeRearm(keys.rearm(st.originId, e.source, e.sessionId), { originId: st.originId, source: e.source, sessionId: e.sessionId, machineId, workspaceId: st.tenant.workspaceId });
      n++;
    }
  }
  return n;
}

/**
 * Option (i)'s reconciliation: 062340 records no session, so any erase of the org refuses every unpublished effect of
 * it. For every refused effect of every settled stage, `covers` answers from the erasure SOURCES (which carry scope)
 * whether an erasure actually covers that session; an uncovered one is republished under the EXCLUSIVE publish with a
 * fresh bound (`freshBound`, a snapshot taken BEFORE the coverage read), so it becomes visible unless an erase
 * committed after that bound refuses it. Covered effects stay refused; a coverage read that fails counts as covered. Returns the answers per effect (by chunk key). The settled marker is not rewritten: readers
 * consult the verdict, not the marker.
 */
export async function reconcileSettledEffects(
  store: ObjectStore,
  keyRoot: string,
  orgId: string,
  decompress: (b: Uint8Array) => Uint8Array,
  vis: CutoverVisibility,
  covers: (t: LedgerTenant, originId: string, source: string, sessionId: string) => Promise<boolean>,
  freshBound: () => Promise<string>,
): Promise<Map<string, PublishAnswer | "covered">> {
  const out = new Map<string, PublishAnswer | "covered">();
  for (const st of await settledStages(store, keyRoot, orgId, decompress)) {
    for (const [sk, e] of Object.entries(st.effects)) {
      if (e.answer === "visible") continue;
      // The bound FIRST, then coverage in statements that start after it, then the publish with that bound. An erase
      // committed before the bound is seen by covers (covered); one committed after it is not visible in the bound, so
      // the EXCLUSIVE publish refuses it (refused_erased). No erase can fall between the two checks.
      const bound = await freshBound();
      let covered: boolean;
      try {
        covered = await covers(st.tenant, st.originId, e.source, e.sessionId);
      } catch {
        covered = true; // unknown is covered: never republish on a failed coverage read (fail closed)
      }
      if (covered) {
        out.set(e.chunkKey, "covered");
        continue;
      }
      out.set(e.chunkKey, await vis.publish({ org: orgId, kind: "drain", chunkKey: e.chunkKey, sessionKey: sk }, { bound }));
    }
  }
  return out;
}

/**
 * Release-before-reconcile guard (fence owner, major B): the publish refuses once the hold is released, so a refused
 * effect left unreconciled at release stays hidden for good. Returns the chunk keys of every refused effect of a
 * settled stage that is neither visible now nor covered by an erasure. A coverage read that fails counts as
 * unreconciled here (release must not proceed on an unknown). The bridge's release step calls it BEFORE the SQL
 * `_release(bridge_complete)` and refuses while the list is not empty; completeOrgBridge re-checks it (defence in depth).
 */
export async function unreconciledSettledEffects(
  store: ObjectStore,
  keyRoot: string,
  orgId: string,
  decompress: (b: Uint8Array) => Uint8Array,
  vis: CutoverVisibility,
  covers: (t: LedgerTenant, originId: string, source: string, sessionId: string) => Promise<boolean>,
): Promise<string[]> {
  const out: string[] = [];
  for (const st of await settledStages(store, keyRoot, orgId, decompress)) {
    const refused = Object.entries(st.effects).filter(([, e]) => e.answer !== "visible");
    if (!refused.length) continue;
    const v = await vis.verdict(orgId, refused.map(([sk, e]) => ({ kind: "drain" as const, chunkKey: e.chunkKey, sessionKey: sk })));
    for (const [, e] of refused) {
      if (v.get(e.chunkKey) === "visible") continue;
      let covered = false;
      try {
        covered = await covers(st.tenant, st.originId, e.source, e.sessionId);
      } catch {
        covered = false;
      }
      if (!covered) out.push(e.chunkKey);
    }
  }
  return out;
}

/**
 * The read-side adapter (sessions-partial-canonical 7d1d94d9aa71, item (a)): `VisibilityVerdicts` for the canonical
 * readers (canonical-projection.ts) over a CutoverVisibility authority. A read scope's chunk keys map to drain effects
 * under the scope's session key (sessionKeyHash(harness, sessionId)). The verdict is keyed by chunk key, the effect's
 * reader identity (design F2), so the mapping needs no manifest index.
 *
 * Fail-closed limits, stated:
 *   - Only drain effects are published today. A chunk written by a direct committed batch (design 2c) has no row, so
 *     it answers `absent`, which is scope_not_yet_visible: never served, never fallback.
 *   - The session key is computed from the scope's (harness, sessionId). If a read scope's session id differs from the
 *     ingest session id the drain published under (an alias, or a canonical id differing from the uploaded one), its
 *     chunks also answer `absent`: refused, never served stale.
 *   - Any error from the authority propagates, giving visibility_unavailable.
 */
export function visibilityVerdictsFor(vis: CutoverVisibility): (chunkKeys: string[], scope: { orgId: string; workspaceId: string; harness: string; sessionId: string }) => Promise<ReadonlyMap<string, Verdict>> {
  return async (chunkKeys, scope) => {
    const sessionKey = sessionKeyHash(scope.harness, scope.sessionId);
    return vis.verdict(scope.orgId, chunkKeys.map((chunkKey) => ({ kind: "drain" as const, chunkKey, sessionKey })));
  };
}
