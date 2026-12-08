/**
 * Operator-only hosted work-groups evidence bootstrap.
 *
 * The migration adds storage and the deployed writer fills it on every normal
 * complete pass. This job is the explicit backfill for already-live sessions:
 * keyset-select a bounded page, mark each selected directory row not-ready and
 * bump its event epoch, then wait for the hosted search-jobs catch-up path to
 * run the normal fenced event+catalog writers. It never reads an object or
 * invents evidence, and it never enables the producer or route.
 *
 * Plan is the default; both modes require the schema-owner URL, while `--apply`
 * also requires the session-pipeline catch-up wrapper to have recorded a
 * successful run in the last five minutes. Apply defaults to one page of 100.
 * Every completed page advances an opaque cursor; an incomplete page stores an
 * opaque run id whose owner-only table records exactly the rows marked by that
 * page. Erasure scrubs a member's identifiers but preserves its opaque ordinal
 * so a rerun retains the exact count. Logs and the final result contain counts
 * only.
 */
import { randomUUID } from "node:crypto";
import { readFileSync, statSync } from "node:fs";
import { isAbsolute } from "node:path";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { expectedSchema } from "../hoopdb/migrate.ts";
import {
  migrationChecksumMatches,
  resolveRenamedLedger,
} from "../hoopdb/migrate-guards.ts";
import { postgresTlsOptions } from "../shared/postgres-tls.ts";
import { supabasePool } from "./lambda.ts";

export const HOSTED_EVIDENCE_MIGRATION =
  "upstream:20261208010000_work_group_hosted_evidence.sql";
export const HOSTED_EVIDENCE_ACTIVATION_MIGRATION =
  "upstream:20261208012000_work_group_evidence_bootstrap_activation.sql";
export const DEFAULT_PAGE_SIZE = 100;
export const DEFAULT_MAX_PAGES = 1;
export const MAX_PAGE_SIZE = 500;
export const CATCH_UP_HEALTH_MAX_AGE_SECONDS = 300;
export const DEFAULT_DEADLINE_SECONDS = 1800;
export const DEFAULT_POLL_MS = 5_000;
export const EXIT = { ok: 0, failed: 1, refused: 2, incomplete: 3 } as const;

export class WorkGroupsEvidenceBootstrapRefused extends Error {
  override name = "WorkGroupsEvidenceBootstrapRefused";
  constructor(readonly code: string) {
    super(`work groups evidence bootstrap refused: ${code}`);
  }
}
const refuse = (code: string): never => {
  throw new WorkGroupsEvidenceBootstrapRefused(code);
};

export type ScopeKey = [
  orgId: string,
  workspaceId: string,
  harness: string,
  sessionId: string,
];
export interface Candidate {
  org_id: string;
  workspace_id: string;
  harness: string;
  session_id: string;
  needs_title: boolean;
  needs_spawn: boolean;
}
interface ResumeState {
  v: 1;
  after: ScopeKey | null;
  /** Exact owner-only membership is stored under run; count includes scrubbed erased members. */
  pending?: { run: string; count: number };
}

const safeKey = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= 512 &&
  !/[\u0000-\u001f\u007f]/u.test(value);
const validScopeKey = (key: unknown): key is ScopeKey =>
  Array.isArray(key) && key.length === 4 && key.every(safeKey);
const validRunId = (run: unknown): run is string =>
  typeof run === "string" && /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u.test(run);
const keyOf = (row: Candidate): ScopeKey => [
  row.org_id,
  row.workspace_id,
  row.harness,
  row.session_id,
];

export function encodeEvidenceCursor(state: ResumeState): string {
  return Buffer.from(JSON.stringify(state), "utf8").toString("base64url");
}
export function decodeEvidenceCursor(value: string): ResumeState {
  if (!/^[A-Za-z0-9_-]{1,65536}$/u.test(value)) refuse("after_invalid");
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(value, "base64url").toString("utf8"));
  } catch {
    return refuse("after_invalid");
  }
  const state = parsed as Partial<ResumeState>;
  if (state.v !== 1 || !(state.after === null || validScopeKey(state.after)) ||
      !(state.pending === undefined ||
        (!!state.pending && typeof state.pending === "object" &&
          validRunId((state.pending as { run?: unknown }).run) &&
          Number.isSafeInteger((state.pending as { count?: unknown }).count) &&
          Number((state.pending as { count?: unknown }).count) >= 1 &&
          Number((state.pending as { count?: unknown }).count) <= MAX_PAGE_SIZE)))
    refuse("after_invalid");
  return state as ResumeState;
}

export interface BootstrapOptions {
  apply: boolean;
  pageSize: number;
  maxPages?: number;
  after?: ResumeState;
  deadlineMs: number;
  pollMs?: number;
}

export function evidenceBootstrapArgs(argv: readonly string[]): BootstrapOptions {
  const out: BootstrapOptions = {
    apply: false,
    pageSize: DEFAULT_PAGE_SIZE,
    deadlineMs: DEFAULT_DEADLINE_SECONDS * 1000,
  };
  const takesValue = new Set([
    "--page",
    "--max-pages",
    "--after",
    "--deadline-seconds",
  ]);
  const known = new Set(["--apply", "--plan", ...takesValue]);
  const seen = new Set<string>();
  let plan = false;
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (!known.has(arg) || seen.has(arg)) refuse("args_invalid");
    seen.add(arg);
    if (arg === "--apply") out.apply = true;
    else if (arg === "--plan") plan = true;
    else {
      const value = argv[++i];
      if (value === undefined) refuse("args_invalid");
      if (arg === "--after") out.after = decodeEvidenceCursor(value);
      else {
        if (!/^[0-9]+$/u.test(value)) refuse("args_invalid");
        const number = Number(value);
        if (!Number.isSafeInteger(number) || number < 1) refuse("args_invalid");
        if (arg === "--page") {
          if (number > MAX_PAGE_SIZE) refuse("args_invalid");
          out.pageSize = number;
        } else if (arg === "--max-pages") out.maxPages = number;
        else if (number > 86_400) refuse("args_invalid");
        else out.deadlineMs = number * 1000;
      }
    }
  }
  if (plan && out.apply) refuse("args_invalid");
  if (out.apply && out.maxPages === undefined) out.maxPages = DEFAULT_MAX_PAGES;
  return out;
}

const MAX_FILE = 1 << 16;
export function evidenceBootstrapDatabaseUrl(env: NodeJS.ProcessEnv): string {
  const value = env.WORK_GROUPS_EVIDENCE_BOOTSTRAP_DATABASE_URL;
  const file = env.WORK_GROUPS_EVIDENCE_BOOTSTRAP_DATABASE_URL_FILE;
  if (value !== undefined && file !== undefined) refuse("secret_source_ambiguous");
  let text = value ?? "";
  if (file !== undefined) {
    if (!isAbsolute(file)) refuse("file_invalid");
    try {
      const stat = statSync(file);
      if (!stat.isFile() || stat.size < 1 || stat.size > MAX_FILE)
        refuse("file_invalid");
      text = readFileSync(file, "utf8").replace(/\r?\n$/u, "");
    } catch (error) {
      if (error instanceof WorkGroupsEvidenceBootstrapRefused) throw error;
      refuse("file_invalid");
    }
  }
  if (!text) refuse("database_url_missing");
  return text;
}

interface ExpectedSchema {
  names: string[];
  shas?: Record<string, string>;
}

/** Refuse an old image, an unapplied/wrong migration, or a non-owner login. */
export async function assertEvidenceBootstrapReady(
  db: SqlExecutor,
  expected: ExpectedSchema,
): Promise<void> {
  if (!expected.names.includes(HOSTED_EVIDENCE_MIGRATION))
    refuse("migration_not_planned");
  const relations = await db.query<{ missing: number | string; denied: number | string }>(
    `SELECT count(*) FILTER (WHERE c.oid IS NULL) AS missing,
            count(*) FILTER (WHERE c.oid IS NOT NULL AND NOT
              (r.rolsuper OR (c.relowner=r.oid AND NOT c.relforcerowsecurity))) AS denied
       FROM unnest(ARRAY['sessions.session_directory','sessions.session_directory_relationships',
                         'sessions.session_index','sessions.search_catchup_cursor',
                         'sessions.work_group_evidence_bootstrap_members']) AS n(name)
       CROSS JOIN pg_roles AS r
       LEFT JOIN pg_namespace AS ns ON ns.nspname=split_part(n.name,'.',1)
       LEFT JOIN pg_class AS c ON c.relnamespace=ns.oid
                              AND c.relname=split_part(n.name,'.',2)
                              AND c.relkind IN ('r','p')
      WHERE r.rolname=current_user`,
  );
  if (!relations.rows.length || Number(relations.rows[0]!.missing) !== 0)
    refuse("required_relation_missing");
  if (Number(relations.rows[0]!.denied) !== 0) refuse("owner_required");

  const physical = new Map(
    (await db.query<{ name: string; sha256: string }>(
      "SELECT name,sha256 FROM sessions.__96bulls_migrations",
    )).rows.map((row) => [row.name, row.sha256]),
  );
  const shas = expected.shas ?? {};
  const { effective } = resolveRenamedLedger(
    physical,
    (name) => Object.hasOwn(shas, name) ? shas[name] : undefined,
  );
  const planned = shas[HOSTED_EVIDENCE_MIGRATION];
  const recorded = effective.get(HOSTED_EVIDENCE_MIGRATION);
  if (recorded === undefined ||
      (planned !== undefined &&
        !migrationChecksumMatches(HOSTED_EVIDENCE_MIGRATION, recorded, planned)))
    refuse("migration_not_applied");
}

/** `--apply` runtime precondition. The content-free singleton is owner-only;
 * only the runtime wrapper updates it, after the bounded catch-up has returned
 * successfully. Database time avoids trusting the operator host's clock. */
export async function assertEvidenceCatchUpHealthy(
  db: SqlExecutor,
  expected: ExpectedSchema,
): Promise<void> {
  if (!expected.names.includes(HOSTED_EVIDENCE_ACTIVATION_MIGRATION))
    refuse("catch_up_health_migration_not_planned");

  const relation = (await db.query<{ present: boolean; owner_ok: boolean }>(
    `SELECT c.oid IS NOT NULL AS present,
            coalesce(r.rolsuper OR (c.relowner=r.oid AND NOT c.relforcerowsecurity),false) AS owner_ok
       FROM pg_roles AS r
       LEFT JOIN pg_namespace AS ns ON ns.nspname='sessions'
       LEFT JOIN pg_class AS c ON c.relnamespace=ns.oid
                              AND c.relname='work_group_evidence_catch_up_health'
                              AND c.relkind IN ('r','p')
      WHERE r.rolname=current_user`,
  )).rows[0];
  if (!relation?.present) refuse("catch_up_health_relation_missing");
  if (!relation.owner_ok) refuse("owner_required");

  const recorded = (await db.query<{ sha256: string }>(
    "SELECT sha256 FROM sessions.__96bulls_migrations WHERE name=$1",
    [HOSTED_EVIDENCE_ACTIVATION_MIGRATION],
  )).rows[0]?.sha256;
  const planned = expected.shas?.[HOSTED_EVIDENCE_ACTIVATION_MIGRATION];
  if (recorded === undefined ||
      (planned !== undefined &&
       !migrationChecksumMatches(HOSTED_EVIDENCE_ACTIVATION_MIGRATION, recorded, planned)))
    refuse("catch_up_health_migration_not_applied");

  const healthy = (await db.query<{ healthy: boolean }>(
    `SELECT EXISTS(
       SELECT 1 FROM sessions.work_group_evidence_catch_up_health
        WHERE singleton
          AND last_success_at >= clock_timestamp() - ($1::integer * interval '1 second')
          AND last_success_at <= clock_timestamp() + interval '1 minute'
     ) AS healthy`,
    [CATCH_UP_HEALTH_MAX_AGE_SECONDS],
  )).rows[0]?.healthy;
  if (healthy !== true) refuse("hosted_drain_unavailable");
}

const QUALIFYING_RELATIONSHIP = `EXISTS (
  SELECT 1 FROM sessions.session_directory_relationships AS r
   WHERE r.org_id=d.org_id AND r.workspace_id=d.workspace_id
     AND r.harness=d.harness AND r.parent_session_id=d.session_id
     AND r.relationship_kind IN ('spawn','subagent')
     AND r.evidence_kind='tool_use')`;
const NEEDS_TITLE = "d.task_title IS NOT NULL AND d.task_title_event IS NULL";
const NEEDS_SPAWN =
  `d.work_group_spawn_evidence_version=0 AND ${QUALIFYING_RELATIONSHIP}`;

export async function evidenceCandidatePage(
  db: SqlExecutor,
  after: ScopeKey | null,
  limit: number,
): Promise<Candidate[]> {
  return (await db.query<Candidate>(
    `SELECT d.org_id,d.workspace_id,d.harness,d.session_id,
            (${NEEDS_TITLE}) AS needs_title,(${NEEDS_SPAWN}) AS needs_spawn
       FROM sessions.session_directory AS d
      WHERE d.deleted_at IS NULL AND d.event_projection_ready
        AND (${NEEDS_TITLE} OR ${NEEDS_SPAWN})
        AND ($1::text IS NULL OR (d.org_id,d.workspace_id,d.harness,d.session_id) > ($1,$2,$3,$4))
        AND EXISTS (SELECT 1 FROM sessions.session_index AS i
                     WHERE i.org_id=d.org_id AND i.workspace_id=d.workspace_id
                       AND i.harness=d.harness
                       AND coalesce(i.canonical_session_id,i.session_id)=d.session_id
                       AND i.deleted_at IS NULL)
      ORDER BY d.org_id,d.workspace_id,d.harness,d.session_id
      LIMIT $5`,
    [...(after ?? [null, null, null, null]), limit],
  )).rows;
}

/** One autocommit batch. The epoch bump fences an already-running old pass. */
export async function markEvidenceBatch(
  db: SqlExecutor,
  after: ScopeKey | null,
  limit: number,
  runId: string,
): Promise<Candidate[]> {
  return (await db.query<Candidate>(
    `WITH candidates AS MATERIALIZED (
       SELECT d.org_id,d.workspace_id,d.harness,d.session_id,
              (${NEEDS_TITLE}) AS needs_title,(${NEEDS_SPAWN}) AS needs_spawn
         FROM sessions.session_directory AS d
        WHERE d.deleted_at IS NULL AND d.event_projection_ready
          AND (${NEEDS_TITLE} OR ${NEEDS_SPAWN})
          AND ($1::text IS NULL OR (d.org_id,d.workspace_id,d.harness,d.session_id) > ($1,$2,$3,$4))
          AND EXISTS (SELECT 1 FROM sessions.session_index AS i
                       WHERE i.org_id=d.org_id AND i.workspace_id=d.workspace_id
                         AND i.harness=d.harness
                         AND coalesce(i.canonical_session_id,i.session_id)=d.session_id
                         AND i.deleted_at IS NULL)
        ORDER BY d.org_id,d.workspace_id,d.harness,d.session_id
        LIMIT $5
        FOR UPDATE),
     marked AS (
       UPDATE sessions.session_directory AS d
          SET event_projection_ready=false,
              event_projection_epoch=d.event_projection_epoch+1
         FROM candidates AS c
        WHERE (d.org_id,d.workspace_id,d.harness,d.session_id)=
              (c.org_id,c.workspace_id,c.harness,c.session_id)
        RETURNING d.org_id,d.workspace_id,d.harness,d.session_id),
     persisted AS (
       INSERT INTO sessions.work_group_evidence_bootstrap_members
         (run_id,member_no,org_id,workspace_id,harness,session_id)
       SELECT $6::uuid,
              row_number() OVER (ORDER BY c.org_id,c.workspace_id,c.harness,c.session_id)::smallint,
              c.org_id,c.workspace_id,c.harness,c.session_id
         FROM candidates AS c JOIN marked AS m
         USING(org_id,workspace_id,harness,session_id)
       RETURNING org_id,workspace_id,harness,session_id)
     SELECT c.* FROM candidates AS c JOIN persisted AS m
       USING(org_id,workspace_id,harness,session_id)
      ORDER BY c.org_id,c.workspace_id,c.harness,c.session_id`,
    [...(after ?? [null, null, null, null]), limit, runId],
  )).rows;
}

/** The public operator path may recover an already-marked page while runtime
 * health is stale, but it must never start a new page on that stale proof.
 * Keep the freshness check and the fenced mark in one transaction so a page
 * cannot be admitted after a startup-only check has expired. */
export async function markEvidenceBatchIfHealthy(
  db: SqlExecutor,
  expected: ExpectedSchema,
  after: ScopeKey | null,
  limit: number,
  runId: string,
): Promise<Candidate[]> {
  let transactionOpen = false;
  try {
    await db.query("BEGIN ISOLATION LEVEL READ COMMITTED");
    transactionOpen = true;
    await assertEvidenceCatchUpHealthy(db, expected);
    const batch = await markEvidenceBatch(db, after, limit, runId);
    // READ COMMITTED takes a new snapshot per statement. Recheck immediately
    // before commit so a heartbeat that expires while the fenced mark runs
    // rolls the directory update and membership insert back together.
    await assertEvidenceCatchUpHealthy(db, expected);
    await db.query("COMMIT");
    transactionOpen = false;
    return batch;
  } catch (error) {
    if (transactionOpen) await db.query("ROLLBACK").catch(() => undefined);
    throw error;
  }
}

export async function incompleteEvidenceBatch(
  db: SqlExecutor,
  runId: string,
): Promise<{ members: number; incomplete: number }> {
  const { rows } = await db.query<{ members: number | string; incomplete: number | string }>(
    `SELECT count(*) AS members,
            count(*) FILTER (WHERE NOT m.erased AND d.deleted_at IS NULL
              AND EXISTS (SELECT 1 FROM sessions.session_index AS i
                           WHERE i.org_id=d.org_id AND i.workspace_id=d.workspace_id
                             AND i.harness=d.harness
                             AND coalesce(i.canonical_session_id,i.session_id)=d.session_id
                             AND i.deleted_at IS NULL)
              AND (NOT d.event_projection_ready OR ${NEEDS_TITLE} OR ${NEEDS_SPAWN})) AS incomplete
       FROM sessions.work_group_evidence_bootstrap_members AS m
       LEFT JOIN sessions.session_directory AS d
         USING(org_id,workspace_id,harness,session_id)
      WHERE m.run_id=$1::uuid`,
    [runId],
  );
  return {
    members: Number(rows[0]?.members ?? 0),
    incomplete: Number(rows[0]?.incomplete ?? 0),
  };
}

/** Discover the oldest committed page after a process exits before it can
 * print its cursor. The exact rows, including identifier-free erased ordinals,
 * remain the membership table's authority. */
export async function discoverEvidenceBatch(
  db: SqlExecutor,
): Promise<NonNullable<ResumeState["pending"]> | null> {
  const { rows } = await db.query<{
    run: string;
    count: number | string;
  }>(
    `SELECT run_id::text AS run,count(*) AS count
       FROM sessions.work_group_evidence_bootstrap_members
      GROUP BY run_id
      ORDER BY min(created_at),run_id
      LIMIT 1`,
  );
  const row = rows[0];
  if (!row) return null;
  const count = Number(row.count);
  if (!validRunId(row.run) || !Number.isSafeInteger(count) || count < 1 || count > MAX_PAGE_SIZE)
    refuse("pending_membership_invalid");
  return { run: row.run, count };
}

export async function clearEvidenceBatch(db: SqlExecutor, runId: string): Promise<number> {
  return (await db.query(
    "DELETE FROM sessions.work_group_evidence_bootstrap_members WHERE run_id=$1::uuid RETURNING 1",
    [runId],
  )).rows.length;
}

export async function outstandingEvidence(db: SqlExecutor): Promise<number> {
  const { rows } = await db.query<{ outstanding: number | string }>(
    `SELECT count(*) AS outstanding FROM sessions.session_directory AS d
      WHERE d.deleted_at IS NULL AND (${NEEDS_TITLE} OR ${NEEDS_SPAWN})
        AND EXISTS (SELECT 1 FROM sessions.session_index AS i
                     WHERE i.org_id=d.org_id AND i.workspace_id=d.workspace_id
                       AND i.harness=d.harness
                       AND coalesce(i.canonical_session_id,i.session_id)=d.session_id
                       AND i.deleted_at IS NULL)`,
  );
  return Number(rows[0]?.outstanding ?? 0);
}

export async function hasEvidenceCandidateAfter(
  db: SqlExecutor,
  after: ScopeKey | null,
): Promise<boolean> {
  return (await evidenceCandidatePage(db, after, 1)).length === 1;
}

export interface BootstrapResult {
  mode: "plan" | "apply";
  pages: number;
  candidates: number;
  marked: number;
  outstanding: number;
  complete: boolean;
  next_after?: string;
}

export async function runEvidenceBootstrap(
  db: SqlExecutor,
  options: BootstrapOptions,
  io: {
    now?: () => number;
    sleep?: (ms: number) => Promise<void>;
    log?: (event: Record<string, unknown>) => void;
    markPage?: (after: ScopeKey | null, limit: number, runId: string) => Promise<Candidate[]>;
  } = {},
): Promise<BootstrapResult> {
  const now = io.now ?? Date.now;
  const sleep = io.sleep ?? ((ms: number) => new Promise((resolve) => setTimeout(resolve, ms)));
  const pollMs = options.pollMs ?? DEFAULT_POLL_MS;
  const started = now();
  let state = options.after ?? { v: 1 as const, after: null };
  const result: BootstrapResult = {
    mode: options.apply ? "apply" : "plan",
    pages: 0,
    candidates: 0,
    marked: 0,
    outstanding: 0,
    complete: false,
  };

  const deadlineReached = () => now() - started >= options.deadlineMs;
  const stop = (cursor: ResumeState, outstanding = 0): BootstrapResult => {
    result.outstanding = outstanding;
    result.next_after = encodeEvidenceCursor(cursor);
    return result;
  };
  const wait = async (
    pending: NonNullable<ResumeState["pending"]>,
  ): Promise<number | "already_cleared" | null> => {
    for (;;) {
      if (deadlineReached()) return pending.count;
      const observed = await incompleteEvidenceBatch(db, pending.run);
      // Clearing is the last committed operation for a completed page. A
      // process may exit before returning its successor cursor, so replaying
      // the saved pending cursor must treat an absent run as already complete
      // and rescan from the cursor's original source position.
      if (observed.members === 0) return "already_cleared";
      if (observed.members !== pending.count) refuse("pending_membership_invalid");
      if (deadlineReached()) return observed.incomplete;
      if (observed.incomplete === 0) return null;
      const left = options.deadlineMs - (now() - started);
      io.log?.({ event: "work_groups_evidence_bootstrap_wait", count: observed.incomplete });
      await sleep(Math.min(pollMs, left));
    }
  };

  // A committed mark can outlive the process before any cursor reaches the
  // operator. Always reconcile exact durable membership before marking another
  // page. After a clear, retaining the caller's prior key (or null) is replay
  // safe: a crash before the next cursor is printed simply rescans current
  // candidates, while completed rows no longer qualify.
  if (options.apply && !state.pending) {
    for (;;) {
      if (deadlineReached()) return stop(state);
      const discovered = await discoverEvidenceBatch(db);
      if (!discovered) break;
      const incomplete = await wait(discovered);
      if (typeof incomplete === "number")
        return stop({ v: 1, after: state.after, pending: discovered }, incomplete);
      if (incomplete !== "already_cleared") {
        if (deadlineReached())
          return stop({ v: 1, after: state.after, pending: discovered });
        if (await clearEvidenceBatch(db, discovered.run) !== discovered.count)
          refuse("pending_membership_invalid");
      }
    }
  }

  if (options.apply && state.pending) {
    const incomplete = await wait(state.pending);
    if (typeof incomplete === "number") return stop(state, incomplete);
    if (incomplete !== "already_cleared") {
      if (deadlineReached()) return stop(state);
      if (await clearEvidenceBatch(db, state.pending.run) !== state.pending.count)
        refuse("pending_membership_invalid");
    }
    // Resume from exactly the same source key the pending page used. Its
    // completed members no longer qualify, while an earlier candidate that
    // appeared beside a recovered orphan cannot be skipped.
    state = { v: 1, after: state.after };
  }

  for (;;) {
    if (deadlineReached()) return stop(state);
    const runId = options.apply ? randomUUID() : undefined;
    const batch = options.apply
      ? await (io.markPage ?? ((after, limit, run) => markEvidenceBatch(db, after, limit, run)))(
        state.after, options.pageSize, runId!,
      )
      : await evidenceCandidatePage(db, state.after, options.pageSize);
    if (!batch.length) break;
    result.pages++;
    result.candidates += batch.length;
    if (options.apply) {
      result.marked += batch.length;
      const pending: ResumeState = { v: 1, after: state.after, pending: {
        run: runId!, count: batch.length,
      } };
      if (deadlineReached()) return stop(pending, batch.length);
      const incomplete = await wait(pending.pending!);
      if (typeof incomplete === "number") return stop(pending, incomplete);
      if (incomplete !== "already_cleared") {
        if (deadlineReached()) return stop(pending);
        if (await clearEvidenceBatch(db, runId!) !== batch.length)
          refuse("pending_membership_invalid");
      }
    }
    state = { v: 1, after: keyOf(batch.at(-1)!) };
    io.log?.({
      event: "work_groups_evidence_bootstrap_page",
      page: result.pages,
      count: batch.length,
    });
    if (batch.length < options.pageSize) break;
    if (options.maxPages !== undefined && result.pages >= options.maxPages) {
      if (deadlineReached()) return stop(state);
      result.outstanding = await outstandingEvidence(db);
      if (deadlineReached()) return stop(state, result.outstanding);
      const more = await hasEvidenceCandidateAfter(db, state.after);
      result.complete = !more && (!options.apply || result.outstanding === 0);
      if (!result.complete) result.next_after = encodeEvidenceCursor(state);
      return result;
    }
  }
  if (deadlineReached()) return stop(state);
  result.outstanding = await outstandingEvidence(db);
  // Plan proves it reached the end of the keyset without writing; outstanding
  // is the count an apply run would repair, not a reason for plan to exit 3.
  result.complete = !options.apply || result.outstanding === 0;
  if (!result.complete) result.next_after = encodeEvidenceCursor(state);
  return result;
}

export async function runEvidenceBootstrapMain(
  env: NodeJS.ProcessEnv,
  argv: readonly string[],
): Promise<BootstrapResult> {
  const options = evidenceBootstrapArgs(argv);
  const pool = supabasePool(
    evidenceBootstrapDatabaseUrl(env),
    1,
    postgresTlsOptions(env),
  );
  const client = await pool.pool.connect();
  const db: SqlExecutor = {
    query: async <R>(text: string, params?: unknown[]) => ({
      rows: (await client.query(text, params as unknown[])).rows as R[],
    }),
  };
  try {
    await db.query("SET statement_timeout='30s'");
    await db.query("SET lock_timeout='1s'");
    const expected = await expectedSchema();
    await assertEvidenceBootstrapReady(db, expected);
    return await runEvidenceBootstrap(db, options, {
      log: (event) => console.error(JSON.stringify(event)),
      markPage: (after, limit, runId) => markEvidenceBatchIfHealthy(
        db, expected, after, limit, runId,
      ),
    });
  } finally {
    client.release();
    await pool.end().catch(() => {});
  }
}

if (import.meta.main) {
  runEvidenceBootstrapMain(process.env, process.argv.slice(2))
    .then((result) => {
      console.log(JSON.stringify({ event: "work_groups_evidence_bootstrap", ...result }));
      process.exit(result.complete ? EXIT.ok : EXIT.incomplete);
    })
    .catch((error) => {
      const refused = error instanceof WorkGroupsEvidenceBootstrapRefused;
      const code = refused ? error.code
        : typeof (error as { code?: unknown })?.code === "string"
          ? String((error as { code: string }).code) : "bootstrap_failed";
      console.error(JSON.stringify({ event: "work_groups_evidence_bootstrap", error: code }));
      process.exit(refused ? EXIT.refused : EXIT.failed);
    });
}
