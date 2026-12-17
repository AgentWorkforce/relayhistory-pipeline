/** Synthetic sessions and the real operator erase functions, for the erase fence suites (PGlite and PostgreSQL). */
import type { PGlite } from "@electric-sql/pglite";
import type { ManifestV1, ObjectStore } from "../../shared/vendor.ts";
import type { HoopDb } from "../../shared/db.ts";
import type { ModelTransportRequest } from "../engine/model.ts";
import { armWakeup } from "../store.ts";
import { briefTick } from "../worker.ts";
import type { BriefConfig } from "../config.ts";
import { FakeModel, KEY, mapReader, pointer, tempStore, testConfig, transcript } from "./harness.ts";

export type Key = typeof KEY;
export const keyOf = (sessionId: string): Key => ({ ...KEY, sessionId });
/** Planted in every synthetic transcript: must never reach a log line. */
export const PLANTED = "PLANTED-ERASE-FENCE-MARKER-41c9";
export const WINDOW = { idleSeconds: 600, maxWaitSeconds: 3600 };

type Sql = { query<R = Record<string, unknown>>(text: string, params?: unknown[]): Promise<{ rows: R[] }> };

/** The layout the operator erase accepts (ingest_operator_runtime_location_valid). */
const manifestKey = (k: Key) =>
  `96bulls/${k.orgId}/v1/ws=${k.workspaceId}/m=m-1/h=${k.harness}/d=2026/10/29/s=${k.sessionId}/manifest.json`;

/** A model whose reply waits for `during`, run while the call is in flight. */
export class HookedModel extends FakeModel {
  during: (() => Promise<unknown>) | null = null;
  override async complete(request: ModelTransportRequest) {
    const hook = this.during;
    this.during = null;
    await hook?.();
    return super.complete(request);
  }
}

/** A worker over `db`; `sql` is any connection used for fixtures. */
export function worker(sql: Sql, db: HoopDb) {
  const files = tempStore();
  // transcript() stores its chunk without the tenant prefix that the erase's manifest layout needs.
  const store = {
    getObject: (key: string) => files.getObject(key.replace(/^96bulls\/[^/]+\//, "")),
  } as unknown as ObjectStore;
  const manifests = new Map<string, ManifestV1>();
  const model = new HookedModel();
  /** Index a session at `revision` and arm a due wakeup, as the indexer does. */
  const upload = async (key: Key, opts: { revision?: number; canonical?: string; arm?: boolean } = {}) => {
    const revision = opts.revision ?? 1;
    const lines = [{ type: "user", timestamp: "2026-10-29T10:00:01.000Z", message: { role: "user", content: `fix the build ${PLANTED}` } }];
    manifests.set(manifestKey(key), await transcript(files, lines, { key, revision }));
    await pointer(sql as unknown as PGlite, { key, revision, manifestKey: manifestKey(key) });
    await sql.query("UPDATE sessions.session_index SET storage_provider='s3', canonical_session_id=coalesce($1, canonical_session_id) WHERE session_id=$2",
      [opts.canonical ?? null, key.sessionId]);
    if (opts.arm === false) return;
    await armWakeup(db, key, WINDOW);
    await due(key);
  };
  const due = (key: Key) =>
    sql.query("UPDATE sessions.session_brief_wakeups SET due_at = now() - interval '1 second' WHERE session_id=$1", [key.sessionId]);
  const tick = (config: Partial<BriefConfig> = { eraseFenceEnforced: true }) =>
    briefTick({ reader: mapReader(manifests), store, transport: model, config: testConfig({ throttleSeconds: 0, ...config }) })(db, new Date());
  /** The canonical-mode housekeeping alone (the parked re-arms): with no model, nothing is claimed. */
  const housekeep = (config: Partial<BriefConfig> = {}) =>
    briefTick({ reader: mapReader(manifests), store, transport: null, canonicalInput: () => Promise.reject(new Error("not used")),
      config: testConfig({ throttleSeconds: 0, eraseFenceEnforced: true, ...config }) })(db, new Date());
  return { model, upload, due, tick, housekeep };
}

const erased = (k: Key) => [k.orgId, k.workspaceId, k.harness, k.sessionId];

/** The runtime's begin, on a connection already in the ingest role. */
export const eraseBegin = (sql: Sql, key: Key) =>
  sql.query("SELECT sessions.ingest_operator_runtime_begin($1,$2,$3,$4,$5,'user','operator','bucket','96bulls',$6) AS r",
    [...erased(key), crypto.randomUUID(), "a".repeat(64)]);

/** Lease and purge the only runnable erase, on a connection already in the ingest role. */
export async function erasePurge(sql: Sql, key: Key) {
  const lease = crypto.randomUUID();
  await sql.query("SELECT sessions.ingest_operator_runtime_next($1)", [lease]);
  await sql.query("SELECT sessions.ingest_operator_runtime_purge($1,$2,$3,$4,$5)", [...erased(key), lease]);
}

/** Everything a brief may leave behind for a session. */
export async function residue(sql: Sql, key: Key) {
  const count = async (table: string, extra = "") =>
    (await sql.query<{ n: number }>(`SELECT count(*)::int AS n FROM sessions.${table} WHERE session_id=$1 ${extra}`, [key.sessionId])).rows[0]!.n;
  return {
    briefs: await count("session_briefs"),
    wakeups: await count("session_brief_wakeups"),
    attempts: await count("session_brief_attempts"),
    liveDirectory: await count("session_directory", "AND deleted_at IS NULL"),
    summaries: await count("session_directory", "AND short_summary IS NOT NULL"),
  };
}
export const NOTHING = { briefs: 0, wakeups: 0, attempts: 0, liveDirectory: 0, summaries: 0 };

/** The fence reader of the summary erase cutover (hoopdb 0007), which this branch's base does not carry. */
export const SUMMARY_FENCE_READER = `
CREATE FUNCTION sessions.summary_write_fenced_v1(p_org text, p_ws text, p_source text, p_sessions text[])
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $fenced$
DECLARE v_fenced boolean;
BEGIN
 IF p_org IS NULL OR p_ws IS NULL OR p_source IS NULL OR p_sessions IS NULL
  OR cardinality(p_sessions) NOT BETWEEN 1 AND 4 OR array_position(p_sessions, NULL) IS NOT NULL THEN
  RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='summary fence: org, workspace, source and 1..4 session ids required';
 END IF;
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION USING ERRCODE='40001', MESSAGE='summary fence: requires a fresh read-committed snapshot';
 END IF;
 IF to_regclass('sessions.session_erasure_fences') IS NULL THEN RETURN false;END IF;
 EXECUTE 'SELECT EXISTS(SELECT 1 FROM sessions.session_erasure_fences AS f
   WHERE f.org_id=$1 AND f.workspace_id=$2 AND f.source=$3 AND f.session_id=ANY($4))'
  INTO v_fenced USING p_org, p_ws, p_source, p_sessions;
 RETURN v_fenced;
END $fenced$;
REVOKE ALL ON FUNCTION sessions.summary_write_fenced_v1(text,text,text,text[]) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION sessions.summary_write_fenced_v1(text,text,text,text[]) TO service_role;`;
