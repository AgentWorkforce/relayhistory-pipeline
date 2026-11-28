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
 * The reader serves a chunk only when its effect is `visible`, checked before and after the IO, or when the chunk is
 * in the enrollment baseline (design 2a). Anything else makes the session `incomplete`: never a subset fold.
 * Direct committed batches under the bridge stamp (design 2c) are not covered here.
 */
import { createHash } from "node:crypto";
import { chunkKeys, isObjectStoreError, objectKey, parseManifest, readAll, type ObjectStore } from "../shared/vendor.ts";
import { layoutComponent } from "../shared/layout-component.ts";
import { CanonicalReadError, type CanonicalLine, type CanonicalSessionRef } from "./drain-materialization.ts";

export type PublishAnswer = "visible" | "refused_erased" | "refused_released" | "refused_token" | "refused_generation";
export type Verdict = "visible" | "revoked" | "absent";

/** One (stage, session) effect. `chunkKey` is its reader identity. */
export interface Effect { org: string; kind: "drain" | "direct"; chunkKey: string; sessionKey: string }

export interface CutoverVisibility {
  /** The EXCLUSIVE-key publish, one effect. Idempotent: a published effect answers `visible` again. */
  publish(e: Effect): Promise<PublishAnswer>;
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
    async publish(e) {
      await sql.query("BEGIN ISOLATION LEVEL READ COMMITTED");
      try {
        const r = String((await sql.query(`SELECT ${s}.publish($1, $2, $3, $4, $5::pg_snapshot) AS r`, [e.org, e.kind, e.chunkKey, e.sessionKey, opts.bound])).rows[0]?.r);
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
  opts: { sessionKey: string; baseline?: ReadonlySet<string> },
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
  const gated = chunks.filter((c) => !opts.baseline?.has(c.key));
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
      const r = JSON.parse(l) as { origin_id: string; record_id: string; revision: string; operation: string };
      lines.push({ text: l, originId: r.origin_id, recordId: r.record_id, revision: Number(r.revision), operation: r.operation });
    }
  }
  // After the IO: an erase that committed during it revokes, and the read is refused (never served stale).
  if (!(await allVisible())) return { state: "incomplete" };
  return { state: "served", lines };
}
