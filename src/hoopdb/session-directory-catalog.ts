/**
 * The write path for the session directory's catalog dimensions
 * (supabase/migrations/20261101050000_session_directory_list.sql): agent names, catalog
 * models, project key and method, initial commit, originator, agent version, and the
 * parent -> child relationship edges.
 *
 * They come from the delivered `session` and `relationship` records, which
 * sessions.session_index does not carry. `directoryCatalogFromProjection` reads them from
 * the rows `projectRelayhistorySession` (packages/pipeline relayhistory-projection.ts)
 * already builds, so project id/key, repository, branch, agents, models and
 * relationships use the same parse as relayhistory's session_catalog.
 *
 * Bounds match the migration's CHECKs and are applied here first. A local path is never
 * stored as a project key (`project_key_method = 'path'`, or a value that looks like an
 * absolute path): plaintext paths leak usernames (docs/session-search-projection.md).
 * Values are metadata only; no transcript text reaches these columns.
 */
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { SessionDirectoryKey } from "./session-directory-summary.ts";

export const MAX_DIRECTORY_AGENTS = 64;
export const MAX_DIRECTORY_MODELS = 64;
export const MAX_DIRECTORY_RELATIONSHIPS = 500;

export const DESKTOP_CATALOG_SCHEMA_READINESS_SQL = `SELECT
  to_regclass('sessions.session_desktop_catalog_control') IS NOT NULL
  AND EXISTS (
    SELECT 1 FROM pg_attribute
     WHERE attrelid=to_regclass('sessions.session_directory')
       AND attname='catalog_forgotten_child_edges' AND NOT attisdropped
  ) AS ready`;

export class DesktopCatalogSchemaUnavailableError extends Error {
  readonly code = "55000";
  readonly reason = "desktop_catalog_031000_not_applied";

  constructor() {
    super("desktop_catalog_031000_not_applied");
    this.name = "DesktopCatalogSchemaUnavailableError";
  }
}

/** Migration 031000 is ready only when both of its writer-facing sentinels exist. */
export async function desktopCatalogSchemaReady(db: SqlExecutor): Promise<boolean> {
  const { rows } = await db.query<{ ready: boolean }>(DESKTOP_CATALOG_SCHEMA_READINESS_SQL);
  if (rows.length !== 1 || typeof rows[0]?.ready !== "boolean")
    throw new Error("desktop_catalog_schema_check_invalid");
  return rows[0].ready;
}

/** Strict preflight used by the desktop writer; the search-stage selector may fall back instead. */
export async function requireDesktopCatalogSchema(db: SqlExecutor): Promise<void> {
  if (!(await desktopCatalogSchemaReady(db))) throw new DesktopCatalogSchemaUnavailableError();
}

export type DirectoryRelationship = {
  relationshipUid: string;
  childSessionId: string | null;
  childModel?: string | null;
  childAgentName?: string | null;
  childAgentType?: string | null;
  /** Recorded relationship semantics; metadata only, never inferred from transcript text. */
  relationshipKind?: string | null;
  evidenceKind?: string | null;
  /** A readable projected event. Both fields are absent unless evidence_ref resolves uniquely. */
  evidenceEventId?: string;
  evidenceObservedAt?: string;
};

export type RelationshipEvidenceReferenceKind =
  | "tool_use_id"
  | "parent_thread_id"
  | "item_id"
  | "child_session_id"
  | "task_id"
  | "none"
  | "opaque";

type RelationshipEvidenceRule = Readonly<{
  referenceKind: RelationshipEvidenceReferenceKind;
  resolvesToolCall: boolean;
}>;

/**
 * relayhistory 80b762b2 provider evidence. Only Claude's two kinds name a tool-use id;
 * the other refs are provider identities and must never be joined to a tool call.
 */
export const RELATIONSHIP_EVIDENCE_RULES: Readonly<Record<string, RelationshipEvidenceRule>> = Object.freeze({
  claude_subagent_meta: { referenceKind: "tool_use_id", resolvesToolCall: true },
  claude_sidechain_records: { referenceKind: "tool_use_id", resolvesToolCall: true },
  codex_session_meta: { referenceKind: "parent_thread_id", resolvesToolCall: false },
  codex_sqlite_item: { referenceKind: "item_id", resolvesToolCall: false },
  // Upstream currently records the spawn-edge status here. Keep it opaque rather than inventing an id type.
  codex_thread_spawn_edge: { referenceKind: "opaque", resolvesToolCall: false },
  opencode_parent_id: { referenceKind: "child_session_id", resolvesToolCall: false },
  muse_subagent_log: { referenceKind: "task_id", resolvesToolCall: false },
  grok_subagent_dir: { referenceKind: "none", resolvesToolCall: false },
  "transcript-entry": { referenceKind: "item_id", resolvesToolCall: false },
  // Pipeline-native fixtures and already-normalized rows retain the canonical tool-use kind.
  tool_use: { referenceKind: "tool_use_id", resolvesToolCall: true },
});

export type NormalizedRelationshipEvidence = Readonly<{
  relationshipKind: string | null;
  evidenceKind: string | null;
  referenceKind: RelationshipEvidenceReferenceKind;
  resolvesToolCall: boolean;
}>;

/** Known delegated-provider rows become canonical subagent edges; unknown kinds stay opaque. */
export function normalizeRelationshipEvidence(
  relationshipKind: string | null,
  evidenceKind: string | null,
): NormalizedRelationshipEvidence {
  if (evidenceKind === null)
    return { relationshipKind, evidenceKind, referenceKind: "none", resolvesToolCall: false };
  if (!Object.hasOwn(RELATIONSHIP_EVIDENCE_RULES, evidenceKind))
    return { relationshipKind, evidenceKind, referenceKind: "opaque", resolvesToolCall: false };
  const rule = RELATIONSHIP_EVIDENCE_RULES[evidenceKind];
  return {
    relationshipKind: relationshipKind === "delegated" ? "subagent" : relationshipKind,
    evidenceKind: rule.resolvesToolCall ? "tool_use" : evidenceKind,
    referenceKind: rule.referenceKind,
    resolvesToolCall: rule.resolvesToolCall,
  };
}

/** Why a derived catalog is not complete (metadata only; never a value from the source). */
export type DirectoryCatalogIncompleteReason =
  | "models_not_array"
  | "models_non_string"
  | "model_rejected"
  | "models_over_limit"
  | "relationship_uid_invalid"
  | "relationship_metadata_invalid"
  | "relationship_metadata_missing"
  | "relationships_over_limit";

export type DirectoryCatalog = {
  metadataVersion?: 1;
  modelsComplete?: boolean;
  relationshipsComplete?: boolean;
  /** Sorted, deduplicated reasons behind a false modelsComplete/relationshipsComplete. */
  incompleteReasons?: DirectoryCatalogIncompleteReason[];
  /** Recorded, already-scrubbed catalog metadata; never inferred from transcript text. */
  recordedTitle?: string | null;
  /** Desktop-observed Relay registration pair; never an address. */
  registrationIdentity?: { name: string; ref: string } | null;
  agentNames: string[];
  models: string[];
  projectKey: string | null;
  projectKeyMethod: string | null;
  projectId: string | null;
  gitRepo: string | null;
  gitBranch: string | null;
  initialCommit: string | null;
  originator: string | null;
  agentVersion: string | null;
  /** Edges where this session is the parent. */
  relationships: DirectoryRelationship[];
};

/** The subset of a relayhistory projection row this module reads. */
export type CatalogProjectionRow = {
  table: string;
  row: Record<string, unknown>;
};

const codePoints = (value: string) => Array.from(value).length;

function bounded(value: unknown, max: number): string | null {
  if (typeof value !== "string") return null;
  const text = value.trim();
  if (
    text === "" ||
    codePoints(text) > max ||
    /[\u0000-\u001f\u007f]/.test(text)
  )
    return null;
  return text;
}

function opaqueRegistrationRef(value: unknown): string | null {
  return typeof value === "string" && /^[A-Za-z0-9_-]{1,128}$/u.test(value)
    ? value
    : null;
}

function relayRegistrationName(value: unknown): string | null {
  return typeof value === "string" && value.length <= 48 &&
    /^[a-z0-9][a-z0-9-]*[a-z0-9]$/u.test(value) && !value.includes("--")
    ? value
    : null;
}

function looksLikeLocalPath(value: string): boolean {
  return (
    value.startsWith("/") ||
    value.startsWith("~") ||
    /^[A-Za-z]:[\\/]/.test(value) ||
    value.startsWith("\\\\") ||
    value.startsWith("file:")
  );
}

function catalogProjectId(row: Record<string, unknown>): string | null {
  const key = bounded(row.project_key, 512);
  const method = bounded(row.project_key_method, 64);
  if (
    key !== null &&
    !["path", "path_fallback"].includes(method ?? "") &&
    /^[^/~.\\:\s][^\\:\s]*\/[^\\:\s]+$/.test(key)
  )
    return /^[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+\/[^/]+\/.+/s.test(key)
      ? key.slice(key.indexOf("/") + 1)
      : key;
  for (const candidate of [row.project_id, row.project]) {
    const value = bounded(candidate, 512);
    if (value !== null && !looksLikeLocalPath(value)) return value;
  }
  return null;
}

/** A denied or malformed metadata read is an error, never an old-schema fallback. */
async function recordedTitleColumn(db: SqlExecutor): Promise<boolean> {
  const { rows } = await db.query<{ supported: boolean }>(
    "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid=to_regclass('sessions.session_directory') AND attname='recorded_catalog_title' AND NOT attisdropped) AS supported",
  );
  if (typeof rows[0]?.supported !== "boolean") throw new Error("directory_catalog_schema_unavailable");
  return rows[0].supported;
}

/** Rollout compatibility: old directory schemas must keep the pre-identity writer working. */
async function registrationRefColumn(db: SqlExecutor): Promise<boolean> {
  const { rows } = await db.query<{ supported: boolean }>(
    "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid=to_regclass('sessions.session_directory_agents') AND attname='registration_ref' AND NOT attisdropped) AS supported",
  );
  if (typeof rows[0]?.supported !== "boolean") throw new Error("directory_catalog_schema_unavailable");
  return rows[0].supported;
}

/** Rollout compatibility: only the evidence-aware catalog writer marks a
 * parent scope projected, and only after the migration has added both fields. */
async function workGroupSpawnEvidenceColumns(db: SqlExecutor): Promise<boolean> {
  const { rows } = await db.query<{ version: boolean; projected_at: boolean }>(
    `SELECT
       EXISTS(SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid=to_regclass('sessions.session_directory') AND attname='work_group_spawn_evidence_version' AND NOT attisdropped) AS version,
       EXISTS(SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid=to_regclass('sessions.session_directory') AND attname='work_group_spawn_evidence_projected_at' AND NOT attisdropped) AS projected_at`,
  );
  if (typeof rows[0]?.version !== "boolean" || typeof rows[0]?.projected_at !== "boolean")
    throw new Error("directory_catalog_schema_unavailable");
  if (rows[0].version !== rows[0].projected_at)
    throw new Error("directory_catalog_schema_incomplete");
  return rows[0].version;
}

/** Same native-brief then latest-live-pointer precedence as the directory projector.
 * Parameters are fixed by the two statements below, never supplied by a request.
 * The enclosing live CTE binds the physical source to this logical directory row.
 */
function recordedTitlePrioritySql(recorded: "$31" | "$20", physical: "$32" | "$22"): string {
  return `coalesce((SELECT b.title FROM sessions.session_briefs b
    WHERE b.org_id=d.org_id AND b.workspace_id=d.workspace_id AND b.harness=d.harness
      AND b.session_id=${physical}::text AND b.title IS NOT NULL
      AND b.engine_version NOT LIKE 'neon-backfill:%'),
    (SELECT p.title FROM sessions.session_index p
      WHERE p.org_id=d.org_id AND p.workspace_id=d.workspace_id AND p.harness=d.harness
        AND p.session_id=${physical}::text AND p.deleted_at IS NULL
      ORDER BY p.last_activity_at DESC,p.revision DESC,p.machine_id DESC LIMIT 1),
    ${recorded}::text)`;
}

/** lower(btrim(x)) as PostgreSQL computes it for the agent companion table. */
export function normalizeDirectoryAgent(name: string): string {
  return name.trim().toLowerCase();
}

function models(value: unknown): string[] {
  const list = Array.isArray(value) ? value : [];
  return list
    .map((item) => bounded(item, 200))
    .filter((item): item is string => item !== null);
}

type RelationshipEvidence = { eventId: string; observedAt: string };

function projectedRelationshipEvidence(rows: readonly CatalogProjectionRow[]): Map<string, RelationshipEvidence | null> {
  const byToolUse = new Map<string, RelationshipEvidence | null>();
  for (const { table, row } of rows) {
    if (table !== "convergence_events" || row.kind !== "tool_call") continue;
    const record = row.record;
    if (!record || typeof record !== "object" || Array.isArray(record)) continue;
    const payload = (record as Record<string, unknown>).payload;
    if (!payload || typeof payload !== "object" || Array.isArray(payload)) continue;
    const toolUse = bounded((payload as Record<string, unknown>).tool_use_id, 512);
    const eventId = bounded(row.event_id, 2_048);
    const at = typeof row.ts === "string" ? Date.parse(row.ts) : Number.NaN;
    if (!toolUse || !eventId || !Number.isFinite(at)) continue;
    const evidence = { eventId, observedAt: new Date(at).toISOString() };
    const held = byToolUse.get(toolUse);
    // A repeated reference may be a reprojected duplicate only when it names the exact same event.
    // Conflicting event identities fail closed: no relationship edge can cite ambiguous evidence.
    if (held === undefined) byToolUse.set(toolUse, evidence);
    else if (held === null || held.eventId !== evidence.eventId || held.observedAt !== evidence.observedAt)
      byToolUse.set(toolUse, null);
  }
  return byToolUse;
}

/**
 * The tool-use references the session's relationship rows cite (a Claude or canonical tool-use
 * evidence kind and a private `evidence_ref`), bounded exactly as `directoryCatalogFromProjection` reads them.
 * Only the canonical readers' private catalog join calls this; the refs never leave it.
 */
export function relationshipEvidenceRefs(rows: readonly CatalogProjectionRow[]): Set<string> {
  const refs = new Set<string>();
  for (const { table, row } of rows) {
    if (table !== "session_relationships") continue;
    const normalized = normalizeRelationshipEvidence(
      row.relationship === null ? null : bounded(row.relationship, 64),
      row.evidence_kind === null ? null : bounded(row.evidence_kind, 64),
    );
    if (!normalized.resolvesToolCall) continue;
    const ref = bounded(row.evidence_ref, 512);
    if (ref) refs.add(ref);
  }
  return refs;
}

/**
 * A projected `convergence_events` row reduced to what the relationship evidence join reads
 * (kind, event id, timestamp and the tool_use_id), or null when it is not a tool call citing one
 * of `refs`. No tool name, input, output or other payload field is kept, so the result can only
 * ever reach `directoryCatalogFromProjection`, never a shared or public row. A tombstone (null
 * payload) or a row without a tool_use_id is not evidence.
 */
export function relationshipEvidenceRow(
  row: Record<string, unknown>,
  refs: ReadonlySet<string>,
): CatalogProjectionRow | null {
  if (refs.size === 0 || row.kind !== "tool_call") return null;
  const record = row.record;
  if (!record || typeof record !== "object" || Array.isArray(record)) return null;
  const payload = (record as Record<string, unknown>).payload;
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) return null;
  const toolUse = bounded((payload as Record<string, unknown>).tool_use_id, 512);
  if (!toolUse || !refs.has(toolUse)) return null;
  return {
    table: "convergence_events",
    row: { kind: "tool_call", event_id: row.event_id, ts: row.ts, record: { payload: { tool_use_id: toolUse } } },
  };
}

/**
 * The catalog of one session from its projection rows. The newest `session` row wins
 * every scalar (rows are in event order, as the live projection keeps them); agent
 * names and models are the union.
 */
export function directoryCatalogFromProjection(
  rows: readonly CatalogProjectionRow[],
): DirectoryCatalog {
  const catalog: DirectoryCatalog = {
    metadataVersion: 1,
    modelsComplete: true,
    relationshipsComplete: true,
    recordedTitle: null,
    registrationIdentity: null,
    agentNames: [],
    models: [],
    projectKey: null,
    projectKeyMethod: null,
    projectId: null,
    gitRepo: null,
    gitBranch: null,
    initialCommit: null,
    originator: null,
    agentVersion: null,
    relationships: [],
  };
  const agents = new Map<string, string>();
  let registrationIdentity: { name: string; ref: string } | null = null;
  let registrationIdentityInvalid = false;
  const modelSet = new Set<string>();
  const edges = new Map<string, DirectoryRelationship>();
  const relationshipEvidence = projectedRelationshipEvidence(rows);
  const reasons = new Set<DirectoryCatalogIncompleteReason>();
  const modelsIncomplete = (reason: DirectoryCatalogIncompleteReason) => {
    catalog.modelsComplete = false;
    reasons.add(reason);
  };
  const relationshipsIncomplete = (reason: DirectoryCatalogIncompleteReason) => {
    catalog.relationshipsComplete = false;
    reasons.add(reason);
  };
  for (const { table, row } of rows) {
    if (table === "session_catalog") {
      // Match the read DTO bound (UTF-16 length), not only PostgreSQL code points.
      const title = bounded(row.title, 90);
      if (title !== null && title.length <= 90 &&
          !/[\u0000-\u001f\u007f]/.test(row.title as string))
        catalog.recordedTitle = title;

      for (const model of models(row.models)) modelSet.add(model);
      // A missing or unparseable models value (null), or any other non-array, is not a
      // known-empty model list (#182 contextual review, finding 4).
      if (!Array.isArray(row.models)) modelsIncomplete("models_not_array");
      else if (row.models.some((value) => typeof value !== "string"))
        modelsIncomplete("models_non_string");
      if (
        Array.isArray(row.models) &&
        row.models.some(
          (value) =>
            typeof value === "string" &&
            value !== "" &&
            bounded(value, 200) !== value,
        )
      )
        modelsIncomplete("model_rejected");
      catalog.projectKeyMethod =
        bounded(row.project_key_method, 64) ?? catalog.projectKeyMethod;
      catalog.projectKey = bounded(row.project_key, 512) ?? catalog.projectKey;
      catalog.projectId = catalogProjectId(row) ?? catalog.projectId;
      catalog.gitRepo = bounded(row.repo_url, 2048) ?? catalog.gitRepo;
      catalog.gitBranch = bounded(row.git_branch, 512) ?? catalog.gitBranch;
      catalog.initialCommit =
        bounded(row.initial_commit, 64) ?? catalog.initialCommit;
      catalog.originator = bounded(row.originator, 200) ?? catalog.originator;
      catalog.agentVersion =
        bounded(row.agent_version, 200) ?? catalog.agentVersion;
    } else if (table === "session_catalog_agents") {
      const name = bounded(row.agent_name, 200);
      if (name) agents.set(normalizeDirectoryAgent(name), name);
      const carriesRegistration = Object.hasOwn(row, "registration_name") || Object.hasOwn(row, "registration_id");
      if (carriesRegistration) {
        const hasRegistrationName = row.registration_name !== null && row.registration_name !== undefined;
        const hasRegistrationRef = row.registration_id !== null && row.registration_id !== undefined;
        if (!hasRegistrationName && !hasRegistrationRef) continue;
        const registrationName = relayRegistrationName(row.registration_name);
        const registrationRef = opaqueRegistrationRef(row.registration_id);
        if (!registrationName || !registrationRef) registrationIdentityInvalid = true;
        else {
          agents.set(normalizeDirectoryAgent(registrationName), registrationName);
          if (registrationIdentity && (registrationIdentity.name !== registrationName || registrationIdentity.ref !== registrationRef))
            registrationIdentityInvalid = true;
          else registrationIdentity = { name: registrationName, ref: registrationRef };
        }
      }
    } else if (table === "session_relationships") {
      const uid = bounded(row.relationship_uid, 255);
      if (!uid) {
        relationshipsIncomplete("relationship_uid_invalid");
        continue;
      }
      const edge: DirectoryRelationship = {
        relationshipUid: uid,
        childSessionId: bounded(row.child_session_id, 255),
      };
      for (const [raw, key] of [
        ["child_model", "childModel"],
        ["child_agent_name", "childAgentName"],
        ["child_agent_type", "childAgentType"],
      ] as const) {
        if (Object.hasOwn(row, raw)) {
          const value = row[raw];
          if (value === null) edge[key] = null;
          else if (
            typeof value === "string" &&
            Array.from(value).length <= 200 &&
            !/[\u0000-\u001f\u007f]/u.test(value)
          )
            edge[key] = value;
          else {
            edge[key] = null;
            relationshipsIncomplete("relationship_metadata_invalid");
          }
        } else relationshipsIncomplete("relationship_metadata_missing");
      }
      const rawRelationshipKind = Object.hasOwn(row, "relationship")
        ? row.relationship === null ? null : bounded(row.relationship, 64)
        : undefined;
      const rawEvidenceKind = Object.hasOwn(row, "evidence_kind")
        ? row.evidence_kind === null ? null : bounded(row.evidence_kind, 64)
        : undefined;
      const normalizedEvidence = normalizeRelationshipEvidence(
        rawRelationshipKind ?? null,
        rawEvidenceKind ?? null,
      );
      if (rawRelationshipKind !== undefined) edge.relationshipKind = normalizedEvidence.relationshipKind;
      if (rawEvidenceKind !== undefined) edge.evidenceKind = normalizedEvidence.evidenceKind;
      const evidenceRef = bounded(row.evidence_ref, 512);
      const evidence = normalizedEvidence.resolvesToolCall && evidenceRef
        ? relationshipEvidence.get(evidenceRef)
        : undefined;
      if (evidence) {
        edge.evidenceEventId = evidence.eventId;
        edge.evidenceObservedAt = evidence.observedAt;
      }
      edges.set(uid, edge);
    }
  }
  if (
    catalog.projectKey !== null &&
    (catalog.projectKeyMethod === "path" ||
      looksLikeLocalPath(catalog.projectKey))
  )
    catalog.projectKey = null;
  catalog.agentNames = [...agents.entries()]
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([, name]) => name)
    .slice(0, MAX_DIRECTORY_AGENTS);
  if (modelSet.size > MAX_DIRECTORY_MODELS) modelsIncomplete("models_over_limit");
  if (edges.size > MAX_DIRECTORY_RELATIONSHIPS)
    relationshipsIncomplete("relationships_over_limit");
  if (reasons.size) catalog.incompleteReasons = [...reasons].sort();
  catalog.registrationIdentity = registrationIdentityInvalid ? null : registrationIdentity;
  catalog.models = [...modelSet].sort().slice(0, MAX_DIRECTORY_MODELS);
  catalog.relationships = [...edges.entries()]
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .slice(0, MAX_DIRECTORY_RELATIONSHIPS)
    .map(([, edge]) => edge);
  return catalog;
}

/**
 * Store one session's catalog on its live directory row and replace its agent and
 * relationship rows, in ONE statement (atomic on any executor, no transaction needed).
 *
 * The statement first locks the live row (`SELECT ... FOR UPDATE`). Every write joins
 * that lock, so:
 *   - a tombstone that committed first leaves no live row: nothing is written
 *     (returns written: false);
 *   - a tombstone that arrives later blocks on the row lock until this statement
 *     commits, and its triggers (session_directory_forget_catalog) then remove what
 *     this wrote. No agent row or parent edge can outlive the tombstone (M3, #124 review).
 *
 * Agent rows copy the locked row's last_activity_at; the companions_follow trigger keeps
 * them in step afterwards. An edge naming a child whose directory row is a tombstone is
 * not written, so a re-delivered parent cannot reintroduce an erased child's id. (A child
 * whose row was hard-deleted is indistinguishable from one not uploaded yet.)
 *
 * Writer epoch (adversarial review of #182, Low 3): the live row is written only while its
 * `event_projection_epoch` still equals `options.expectedEpoch`, the epoch the caller's source
 * read was fenced on. A stale writer writes nothing and returns `{ written: false,
 * staleEpoch: true }`; it never overwrites a newer projection.
 *
 * Forget tracking (migration 20261105031000): every named child row is locked FOR SHARE in
 * session-id order after the parent row, so a concurrent tombstone or restore of a child
 * either committed before this statement read it, or waits for this transaction and then
 * re-queues this parent. When an edge is dropped because its child is a tombstone the row
 * records `catalog_forgotten_child_edges`, which keeps the parent on the watch list: restoring
 * or purging a tombstone in its (org, workspace, harness) makes it pending reprojection again.
 * Requires 20261105022000 and 20261105031000 applied.
 */
export async function writeDirectoryCatalog(
  db: SqlExecutor,
  key: SessionDirectoryKey,
  input: DirectoryCatalog,
  options: { expectedEpoch: string; sourceSessionId?: string },
): Promise<{ written: boolean; staleEpoch?: true }> {
  await requireDesktopCatalogSchema(db);
  const expectedEpoch = options?.expectedEpoch;
  if (typeof expectedEpoch !== "string" || !/^(0|[1-9][0-9]{0,18})$/.test(expectedEpoch))
    throw new Error("directory_catalog_epoch_invalid");
  const hasRegistrationRef = await registrationRefColumn(db);
  const hasWorkGroupSpawnEvidence = await workGroupSpawnEvidenceColumns(db);
  // Re-derive through the same bounds, so a caller cannot bypass them.
  const catalog = directoryCatalogFromProjection([
    {
      table: "session_catalog",
      row: {
        title: input.recordedTitle,
        models: input.models,
        project_key: input.projectKey,
        project_key_method: input.projectKeyMethod,
        project_id: input.projectId,
        repo_url: input.gitRepo,
        git_branch: input.gitBranch,
        initial_commit: input.initialCommit,
        originator: input.originator,
        agent_version: input.agentVersion,
      },
    },
    ...input.agentNames.map((agent_name) => ({
      table: "session_catalog_agents",
      row: { agent_name },
    })),
    ...(hasRegistrationRef && input.registrationIdentity ? [{
      table: "session_catalog_agents",
      row: {
        agent_name: input.registrationIdentity.name,
        registration_name: input.registrationIdentity.name,
        registration_id: input.registrationIdentity.ref,
      },
    }] : []),
    ...input.relationships.map((edge) => ({
      table: "session_relationships",
      row: {
        relationship_uid: edge.relationshipUid,
        child_session_id: edge.childSessionId,
        child_model: edge.childModel ?? null,
        child_agent_name: edge.childAgentName ?? null,
        child_agent_type: edge.childAgentType ?? null,
        relationship: edge.relationshipKind ?? null,
        evidence_kind: edge.evidenceKind ?? null,
      },
    })),
  ]);
  const inputEdges = new Map(input.relationships.map((edge) => [edge.relationshipUid, edge]));
  for (const edge of catalog.relationships) {
    const raw = inputEdges.get(edge.relationshipUid);
    const eventId = bounded(raw?.evidenceEventId, 2_048);
    const observedAt = typeof raw?.evidenceObservedAt === "string" ? Date.parse(raw.evidenceObservedAt) : Number.NaN;
    if (edge.evidenceKind === "tool_use" && eventId !== null && Number.isFinite(observedAt)) {
      edge.evidenceEventId = eventId;
      edge.evidenceObservedAt = new Date(observedAt).toISOString();
    }
  }
  const hasRecordedValue = catalog.recordedTitle !== null;
  const hasRecordedTitle = await recordedTitleColumn(db);
  if (hasRecordedValue && !hasRecordedTitle)
    throw Object.assign(new Error("directory_recorded_title_not_migrated"), { code: "42703" });
  const sourceSessionId = options?.sourceSessionId ?? key.sessionId;
  if (hasRecordedTitle && bounded(sourceSessionId, 255) !== sourceSessionId)
    throw new Error("directory_catalog_source_invalid");
  const qualifiedTitle = `d.event_projection_ready AND d.event_projection_epoch=$28::bigint
    AND EXISTS(SELECT 1 FROM sessions.session_index p WHERE p.org_id=d.org_id
      AND p.workspace_id=d.workspace_id AND p.harness=d.harness
      AND p.session_id=$32::text AND coalesce(p.canonical_session_id,p.session_id)=d.session_id
      AND p.deleted_at IS NULL)`;
  const displayTitle = hasRecordedTitle
    ? `CASE WHEN ${qualifiedTitle} THEN ${recordedTitlePrioritySql("$31", "$32")} ELSE d.title END`
    : "d.title";
  const { rows } = await db.query<{ written: boolean; stale_epoch: boolean }>(
    `WITH identity_input AS MATERIALIZED (
       SELECT $29::text AS name, $30::text AS ref
     ), live AS MATERIALIZED (
       SELECT d.org_id, d.workspace_id, d.harness, d.session_id, d.last_activity_at, d.event_projection_epoch
         FROM sessions.session_directory AS d
        WHERE d.org_id = $1 AND d.workspace_id = $2 AND d.harness = $3 AND d.session_id = $4
          AND d.deleted_at IS NULL AND d.event_projection_epoch = $28::bigint
          ${hasRecordedValue ? `AND d.event_projection_ready AND EXISTS (
            SELECT 1 FROM sessions.session_index p WHERE p.org_id=d.org_id
              AND p.workspace_id=d.workspace_id AND p.harness=d.harness
              AND p.session_id=$32::text AND coalesce(p.canonical_session_id,p.session_id)=d.session_id
              AND p.deleted_at IS NULL)` : ""}
        FOR UPDATE
     ), children AS MATERIALIZED (
       SELECT c.session_id, c.deleted_at IS NOT NULL AS gone
         FROM sessions.session_directory AS c, live AS l
        WHERE c.org_id = l.org_id AND c.workspace_id = l.workspace_id AND c.harness = l.harness
          AND c.session_id = ANY ($17::text[]) AND c.session_id <> l.session_id
        ORDER BY c.session_id
        FOR SHARE OF c
     ), updated AS (
       UPDATE sessions.session_directory AS d
          SET ${hasRecordedTitle ? `recorded_catalog_title = CASE WHEN ${qualifiedTitle} THEN $31::text ELSE d.recorded_catalog_title END, title = ${displayTitle},` : ""}
              agent_names = $5::text[], catalog_models = $6::text[],
              project_key = $7, project_key_method = $8, initial_commit = $9,
              originator = $10, agent_version = $11,
              project_id = coalesce($12, d.project_id),
              git_repo = coalesce($13, d.git_repo),
              git_branch = coalesce($14, d.git_branch),
              -- The scalar agent the search RPC filters on: keep one already projected,
              -- else the first catalog agent, and rebuild the search document with it.
              agent_name = coalesce(d.agent_name, ($5::text[])[1]),
              agent_name_normalized = lower(btrim(coalesce(d.agent_name, ($5::text[])[1]))),
              search_text = sessions.session_directory_search_text(
                ${displayTitle}, d.task_title, coalesce(d.agent_name, ($5::text[])[1]),
                coalesce($12, d.project_id), coalesce($13, d.git_repo),
                coalesce($14, d.git_branch), d.model, d.short_summary),
              catalog_projected_at = now(), catalog_read_projected_at = now(),
              catalog_read_version=$25::smallint,catalog_read_epoch=l.event_projection_epoch,
              catalog_models_complete=$26::boolean,catalog_relationships_complete=$27::boolean,
              ${hasWorkGroupSpawnEvidence ? "work_group_spawn_evidence_version=CASE WHEN d.event_projection_ready AND $27::boolean THEN 1 ELSE 0 END,work_group_spawn_evidence_projected_at=CASE WHEN d.event_projection_ready AND $27::boolean THEN now() ELSE NULL END," : ""}
              catalog_forgotten_child_edges = EXISTS (SELECT 1 FROM children AS k WHERE k.gone)
         FROM live AS l
        WHERE d.org_id = l.org_id AND d.workspace_id = l.workspace_id
          AND d.harness = l.harness AND d.session_id = l.session_id
       RETURNING d.org_id
     ), drop_agents AS (
       DELETE FROM sessions.session_directory_agents AS a
        USING live AS l
        WHERE a.org_id = l.org_id AND a.workspace_id = l.workspace_id
          AND a.harness = l.harness AND a.session_id = l.session_id
          AND (
            NOT (a.agent_name_normalized = ANY ($15::text[]))${hasRegistrationRef ? `
            -- A registration rename may leave the old name in the ordinary agent set. Remove its
            -- unique identity row before put_agents inserts the new identity (then reinsert the old
            -- name below with a NULL ref), or the partial one-registration index raises 23505.
            OR (a.registration_ref IS NOT NULL
                AND a.agent_name_normalized IS DISTINCT FROM
                    lower(btrim((SELECT name FROM identity_input))))` : ""}
          )
       RETURNING 1
     ), put_agents AS (
       INSERT INTO sessions.session_directory_agents
         (org_id, workspace_id, harness, session_id, agent_name, agent_name_normalized, last_activity_at${hasRegistrationRef ? ", registration_ref" : ""})
       SELECT l.org_id, l.workspace_id, l.harness, l.session_id, x.name, lower(btrim(x.name)), l.last_activity_at${hasRegistrationRef ? `,
              CASE WHEN lower(btrim(x.name))=lower(btrim((SELECT name FROM identity_input)))
                THEN (SELECT ref FROM identity_input) ELSE NULL END` : ""}
         FROM live AS l, unnest($5::text[]) AS x(name)
        WHERE (SELECT count(*) FROM drop_agents) >= 0
       ON CONFLICT (org_id, workspace_id, harness, session_id, agent_name_normalized)
       DO UPDATE SET agent_name = excluded.agent_name, last_activity_at = excluded.last_activity_at${hasRegistrationRef ? ",\n                     registration_ref = excluded.registration_ref" : ""}
     ), edges AS (
       SELECT l.org_id, l.workspace_id, l.harness, l.session_id, e.uid, e.child, e.model, e.name, e.agent_type,
              e.relationship_kind,e.evidence_kind,e.evidence_event_id,e.evidence_observed_at
         FROM live AS l, unnest($16::text[], $17::text[], $18::text[], $19::text[], $20::text[],
           $21::text[], $22::text[], $23::text[], $24::timestamptz[])
           AS e(uid, child, model, name, agent_type, relationship_kind, evidence_kind, evidence_event_id, evidence_observed_at)
        WHERE e.child IS NULL OR NOT EXISTS (
          SELECT 1 FROM children AS k WHERE k.session_id = e.child AND k.gone)
     ), drop_edges AS (
       DELETE FROM sessions.session_directory_relationships AS r
        USING live AS l
        WHERE r.org_id = l.org_id AND r.workspace_id = l.workspace_id
          AND r.harness = l.harness AND r.parent_session_id = l.session_id
          AND NOT (r.relationship_uid IN (SELECT e.uid FROM edges AS e))
     ), put_edges AS (
       INSERT INTO sessions.session_directory_relationships
         (org_id, workspace_id, harness, parent_session_id, relationship_uid, child_session_id,child_model,child_agent_name,child_agent_type,
          relationship_kind,evidence_kind,evidence_event_id,evidence_observed_at)
       SELECT e.org_id, e.workspace_id, e.harness, e.session_id, e.uid, e.child,e.model,e.name,e.agent_type,
              e.relationship_kind,e.evidence_kind,e.evidence_event_id,e.evidence_observed_at FROM edges AS e
       ON CONFLICT (org_id, workspace_id, harness, parent_session_id, relationship_uid)
       DO UPDATE SET child_session_id = excluded.child_session_id,child_model=excluded.child_model,
         child_agent_name=excluded.child_agent_name,child_agent_type=excluded.child_agent_type,
         relationship_kind=excluded.relationship_kind,evidence_kind=excluded.evidence_kind,
         evidence_event_id=excluded.evidence_event_id,evidence_observed_at=excluded.evidence_observed_at
     )
     SELECT EXISTS (SELECT 1 FROM updated) AS written,
            NOT EXISTS (SELECT 1 FROM live) AND EXISTS (
              SELECT 1 FROM sessions.session_directory AS x
               WHERE x.org_id = $1 AND x.workspace_id = $2 AND x.harness = $3 AND x.session_id = $4
                 AND x.deleted_at IS NULL AND x.event_projection_epoch <> $28::bigint) AS stale_epoch`,
    [
      key.orgId,
      key.workspaceId,
      key.harness,
      key.sessionId,
      catalog.agentNames,
      catalog.models,
      catalog.projectKey,
      catalog.projectKeyMethod,
      catalog.initialCommit,
      catalog.originator,
      catalog.agentVersion,
      catalog.projectId,
      catalog.gitRepo,
      catalog.gitBranch,
      catalog.agentNames.map(normalizeDirectoryAgent),
      catalog.relationships.map((edge) => edge.relationshipUid),
      catalog.relationships.map((edge) => edge.childSessionId),
      catalog.relationships.map((edge) => edge.childModel ?? null),
      catalog.relationships.map((edge) => edge.childAgentName ?? null),
      catalog.relationships.map((edge) => edge.childAgentType ?? null),
      catalog.relationships.map((edge) => edge.relationshipKind ?? null),
      catalog.relationships.map((edge) => edge.evidenceKind ?? null),
      catalog.relationships.map((edge) => edge.evidenceEventId ?? null),
      catalog.relationships.map((edge) => edge.evidenceObservedAt ?? null),
      input.metadataVersion === 1 ? 1 : 0,
      input.metadataVersion === 1 &&
        input.modelsComplete === true &&
        catalog.modelsComplete === true,
      input.metadataVersion === 1 &&
        input.relationshipsComplete === true &&
        catalog.relationshipsComplete === true,
      expectedEpoch,
      catalog.registrationIdentity?.name ?? null,
      catalog.registrationIdentity?.ref ?? null,
      ...(hasRecordedTitle ? [catalog.recordedTitle, sourceSessionId] : []),
    ],
  );
  if (rows[0]?.stale_epoch === true) return { written: false, staleEpoch: true };
  return { written: rows[0]?.written === true };
}

/**
 * The pre-#182 catalog writer (0c12036, unchanged until a49219d^1), kept for the search
 * stage while SESSION_DESKTOP_CATALOG_ENABLED is off. Same columns, values and query
 * shape as before #182: agent names, models, project key and method, initial commit,
 * originator, agent version, project id, repo, branch, the scalar agent and search text,
 * catalog_projected_at, agent rows, and parent -> child edges (uid and child id only).
 * It writes none of migration 20261105022000's columns (no child_* edge metadata, no
 * catalog_read_*, no completeness flags). Values are re-derived through the same bounds
 * as `writeDirectoryCatalog`; the extra fields the current derivation adds are ignored.
 */
export async function writeLegacyDirectoryCatalog(
  db: SqlExecutor,
  key: SessionDirectoryKey,
  input: DirectoryCatalog,
  options?: { expectedEpoch: string; sourceSessionId?: string },
): Promise<{ written: boolean }> {
  // Re-derive through the same bounds, so a caller cannot bypass them.
  const hasRegistrationRef = await registrationRefColumn(db);
  const catalog = directoryCatalogFromProjection([
    {
      table: "session_catalog",
      row: {
        title: input.recordedTitle,
        models: input.models,
        project_key: input.projectKey,
        project_key_method: input.projectKeyMethod,
        project_id: input.projectId,
        repo_url: input.gitRepo,
        git_branch: input.gitBranch,
        initial_commit: input.initialCommit,
        originator: input.originator,
        agent_version: input.agentVersion,
      },
    },
    ...input.agentNames.map((agent_name) => ({
      table: "session_catalog_agents",
      row: { agent_name },
    })),
    ...(hasRegistrationRef && input.registrationIdentity ? [{
      table: "session_catalog_agents",
      row: {
        agent_name: input.registrationIdentity.name,
        registration_name: input.registrationIdentity.name,
        registration_id: input.registrationIdentity.ref,
      },
    }] : []),
    ...input.relationships.map((edge) => ({
      table: "session_relationships",
      row: {
        relationship_uid: edge.relationshipUid,
        child_session_id: edge.childSessionId,
      },
    })),
  ]);
  const hasRecordedValue = catalog.recordedTitle !== null;
  const hasRecordedTitle = await recordedTitleColumn(db);
  if (hasRecordedValue && !hasRecordedTitle)
    throw Object.assign(new Error("directory_recorded_title_not_migrated"), { code: "42703" });
  const expectedEpoch = options?.expectedEpoch;
  if (hasRecordedValue &&
      (typeof expectedEpoch !== "string" || !/^(0|[1-9][0-9]{0,18})$/.test(expectedEpoch)))
    throw new Error("directory_catalog_epoch_invalid");
  const sourceSessionId = options?.sourceSessionId ?? key.sessionId;
  if (hasRecordedTitle && bounded(sourceSessionId, 255) !== sourceSessionId)
    throw new Error("directory_catalog_source_invalid");
  const qualifiedTitle = `d.event_projection_ready AND d.event_projection_epoch=$21::bigint
    AND EXISTS(SELECT 1 FROM sessions.session_index p WHERE p.org_id=d.org_id
      AND p.workspace_id=d.workspace_id AND p.harness=d.harness
      AND p.session_id=$22::text AND coalesce(p.canonical_session_id,p.session_id)=d.session_id
      AND p.deleted_at IS NULL)`;
  const displayTitle = hasRecordedTitle
    ? `CASE WHEN ${qualifiedTitle} THEN ${recordedTitlePrioritySql("$20", "$22")} ELSE d.title END`
    : "d.title";
  const { rows } = await db.query<{ written: boolean }>(
    `WITH identity_input AS MATERIALIZED (
       SELECT $18::text AS name, $19::text AS ref
     ), live AS MATERIALIZED (
       SELECT d.org_id, d.workspace_id, d.harness, d.session_id, d.last_activity_at
         FROM sessions.session_directory AS d
        WHERE d.org_id = $1 AND d.workspace_id = $2 AND d.harness = $3 AND d.session_id = $4
          AND d.deleted_at IS NULL
          ${hasRecordedValue ? `AND d.event_projection_ready AND d.event_projection_epoch = $21::bigint
            AND EXISTS (SELECT 1 FROM sessions.session_index p WHERE p.org_id=d.org_id
              AND p.workspace_id=d.workspace_id AND p.harness=d.harness
              AND p.session_id=$22::text AND coalesce(p.canonical_session_id,p.session_id)=d.session_id
              AND p.deleted_at IS NULL)` : ""}
        FOR UPDATE
     ), updated AS (
       UPDATE sessions.session_directory AS d
          SET ${hasRecordedTitle ? `recorded_catalog_title = CASE WHEN ${qualifiedTitle} THEN $20::text ELSE d.recorded_catalog_title END, title = ${displayTitle},` : ""}
              agent_names = $5::text[], catalog_models = $6::text[],
              project_key = $7, project_key_method = $8, initial_commit = $9,
              originator = $10, agent_version = $11,
              project_id = coalesce($12, d.project_id),
              git_repo = coalesce($13, d.git_repo),
              git_branch = coalesce($14, d.git_branch),
              -- The scalar agent the search RPC filters on: keep one already projected,
              -- else the first catalog agent, and rebuild the search document with it.
              agent_name = coalesce(d.agent_name, ($5::text[])[1]),
              agent_name_normalized = lower(btrim(coalesce(d.agent_name, ($5::text[])[1]))),
              search_text = sessions.session_directory_search_text(
                ${displayTitle}, d.task_title, coalesce(d.agent_name, ($5::text[])[1]),
                coalesce($12, d.project_id), coalesce($13, d.git_repo),
                coalesce($14, d.git_branch), d.model, d.short_summary),
              catalog_projected_at = now()
         FROM live AS l
        WHERE d.org_id = l.org_id AND d.workspace_id = l.workspace_id
          AND d.harness = l.harness AND d.session_id = l.session_id
       RETURNING d.org_id
     ), drop_agents AS (
       DELETE FROM sessions.session_directory_agents AS a
        USING live AS l
        WHERE a.org_id = l.org_id AND a.workspace_id = l.workspace_id
          AND a.harness = l.harness AND a.session_id = l.session_id
          AND (
            NOT (a.agent_name_normalized = ANY ($15::text[]))${hasRegistrationRef ? `
            OR (a.registration_ref IS NOT NULL
                AND a.agent_name_normalized IS DISTINCT FROM
                    lower(btrim((SELECT name FROM identity_input))))` : ""}
          )
       RETURNING 1
     ), put_agents AS (
       INSERT INTO sessions.session_directory_agents
         (org_id, workspace_id, harness, session_id, agent_name, agent_name_normalized, last_activity_at${hasRegistrationRef ? ", registration_ref" : ""})
       SELECT l.org_id, l.workspace_id, l.harness, l.session_id, x.name, lower(btrim(x.name)), l.last_activity_at${hasRegistrationRef ? `,
              CASE WHEN lower(btrim(x.name))=lower(btrim((SELECT name FROM identity_input)))
                THEN (SELECT ref FROM identity_input) ELSE NULL END` : ""}
         FROM live AS l, unnest($5::text[]) AS x(name)
        WHERE (SELECT count(*) FROM drop_agents) >= 0
       ON CONFLICT (org_id, workspace_id, harness, session_id, agent_name_normalized)
       DO UPDATE SET agent_name = excluded.agent_name, last_activity_at = excluded.last_activity_at${hasRegistrationRef ? ",\n                     registration_ref = excluded.registration_ref" : ""}
     ), edges AS (
       SELECT l.org_id, l.workspace_id, l.harness, l.session_id, e.uid, e.child
         FROM live AS l, unnest($16::text[], $17::text[]) AS e(uid, child)
        WHERE e.child IS NULL OR NOT EXISTS (
          SELECT 1 FROM sessions.session_directory AS c
           WHERE c.org_id = l.org_id AND c.workspace_id = l.workspace_id
             AND c.harness = l.harness AND c.session_id = e.child AND c.deleted_at IS NOT NULL)
     ), drop_edges AS (
       DELETE FROM sessions.session_directory_relationships AS r
        USING live AS l
        WHERE r.org_id = l.org_id AND r.workspace_id = l.workspace_id
          AND r.harness = l.harness AND r.parent_session_id = l.session_id
          AND NOT (r.relationship_uid IN (SELECT e.uid FROM edges AS e))
     ), put_edges AS (
       INSERT INTO sessions.session_directory_relationships
         (org_id, workspace_id, harness, parent_session_id, relationship_uid, child_session_id)
       SELECT e.org_id, e.workspace_id, e.harness, e.session_id, e.uid, e.child FROM edges AS e
       ON CONFLICT (org_id, workspace_id, harness, parent_session_id, relationship_uid)
       DO UPDATE SET child_session_id = excluded.child_session_id
     )
     SELECT EXISTS (SELECT 1 FROM updated) AS written`,
    [
      key.orgId,
      key.workspaceId,
      key.harness,
      key.sessionId,
      catalog.agentNames,
      catalog.models,
      catalog.projectKey,
      catalog.projectKeyMethod,
      catalog.initialCommit,
      catalog.originator,
      catalog.agentVersion,
      catalog.projectId,
      catalog.gitRepo,
      catalog.gitBranch,
      catalog.agentNames.map(normalizeDirectoryAgent),
      catalog.relationships.map((edge) => edge.relationshipUid),
      catalog.relationships.map((edge) => edge.childSessionId),
      catalog.registrationIdentity?.name ?? null,
      catalog.registrationIdentity?.ref ?? null,
      ...(hasRecordedTitle ? [catalog.recordedTitle, expectedEpoch ?? null, sourceSessionId] : []),
    ],
  );
  return { written: rows[0]?.written === true };
}

/**
 * The catalog writer the search stage uses: the 20261105022000 desktop catalog writer only
 * with SESSION_DESKTOP_CATALOG_ENABLED=1, otherwise the pre-#182 writer.
 * SEARCH_INDEX_ENABLED alone never selects the desktop writer.
 */
export function directoryCatalogWriter(desktopCatalog: boolean): typeof writeDirectoryCatalog {
  return desktopCatalog === true ? writeRuntimeDirectoryCatalog : writeLegacyDirectoryCatalog;
}

/**
 * Runtime search-stage writer. A stage may render the desktop flag before migration 031000 is
 * applied; in that state keep the search pass available by using the byte-compatible legacy
 * writer. Other database failures are never swallowed.
 */
export async function writeRuntimeDirectoryCatalog(
  db: SqlExecutor,
  key: SessionDirectoryKey,
  input: DirectoryCatalog,
  options: { expectedEpoch: string; sourceSessionId?: string },
): Promise<{ written: boolean; staleEpoch?: true }> {
  try {
    return await writeDirectoryCatalog(db, key, input, options);
  } catch (error) {
    if (!(error instanceof DesktopCatalogSchemaUnavailableError)) throw error;
    return writeLegacyDirectoryCatalog(db, key, input, options);
  }
}
