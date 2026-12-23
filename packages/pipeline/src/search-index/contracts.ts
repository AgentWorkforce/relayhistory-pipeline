/**
 * Portable transcript search index contract (SearchIndexAdapter).
 *
 * The index is a DERIVED, rebuildable projection of canonical session content
 * (object storage + HoopDb pointers). Every adapter stores one row per event,
 * keyed by tenant + event identity + ts, and answers the read API's query
 * shape: tenant-scoped keyword/substring search with filters and an exact
 * keyset cursor. Portable matching is defined here and by `matchesQuery`,
 * independently of a backend's locale-specific case matching:
 *
 *   q matches case-insensitively as a literal substring of the first
 *   SEARCH_CONTENT_CHARS code points of `content`, or of `taskTitle`.
 *
 * Page order is (tsMs, sessionId, source, machineId, kind, eventId), ascending
 * or descending, compared as code-point (byte) order. Relevance sorts by score
 * descending, then the same position key. A cursor is the last
 * position served; the next page starts strictly after it.
 *
 * Adapters are trusted code. Tenant ids must come from verified auth: this
 * API filters by them, it does not authenticate them. Errors never carry
 * content, credentials or backend error bodies.
 */

/** Legacy OpenSearch v1 content limit, retained while it serves during cutover. */
export const LEGACY_CONTENT_PREFIX_CHARS = 4096;
/** Searchable content per event, in Unicode code points. Returned content is independent. */
export const SEARCH_CONTENT_CHARS = 65_536;
export const MAX_QUERY_CHARS = 500;
export const MAX_PAGE_LIMIT = 1000;
export const MAX_UPSERT_BATCH = 5000;
/** The most rows one scanFingerprintsPage call may ask for. */
export const MAX_SCAN_PAGE = 5000;
/**
 * The longest SearchQuery.excludeSessionIds list. Equals the read API's
 * PARTIAL_SESSIONS_CAP (src/session-read-api/queries.ts): the read API excludes
 * at most the partial sessions one check lists.
 */
export const MAX_EXCLUDED_SESSIONS = 1000;

export interface SearchTenant {
  readonly orgId: string;
  readonly workspaceId: string;
}

export type SearchMode = "exact" | "relevance";

/** Event identity within a tenant, plus ts (part of the stored row key). */
export interface SearchPosition {
  readonly tsMs: number;
  readonly sessionId: string;
  readonly source: string;
  readonly machineId: string;
  readonly kind: string;
  readonly eventId: string;
}

/** Score is present only on a relevance page. Its tie-break is the full chronological key. */
export interface SearchCursor extends SearchPosition {
  readonly score?: number;
}

export interface SearchEventDocument extends SearchTenant, SearchPosition {
  readonly type: string;
  readonly userId: string;
  readonly actorName: string;
  readonly actorRole: string;
  readonly subagentId: string;
  readonly projectId: string;
  readonly taskTitle: string;
  readonly taskRef: string;
  readonly taskRefId: string;
  readonly tags: readonly string[];
  readonly filesTouched: readonly string[];
  readonly toolName: string;
  readonly toolStatus: string;
  readonly deliveryRecordId: string;
  readonly content: string;
  /** Change fingerprint computed by the projector; compared by reconcile. */
  readonly fingerprint: string;
  /**
   * Monotonic read version (epoch ms of the canonical read). An upsert never
   * replaces a stored row whose version is greater (ClickHouse
   * ReplacingMergeTree semantics), so a slow batch cannot undo a newer one.
   */
  readonly version: number;
}

/**
 * What a query returns: the read API's row shape. `taskRefId` (an index-only
 * filter column) and `deliveryRecordId` are stored but not returned.
 */
export type SearchHit = Omit<SearchEventDocument, "fingerprint" | "version" | "taskRefId" | "deliveryRecordId"> & Pick<SearchCursor, "score">;

/** A stored row's identity and fingerprint, as a reconcile scan returns it. */
export interface SearchFingerprint extends SearchPosition {
  readonly workspaceId: string;
  readonly fingerprint: string;
}

/**
 * The rows of one logical session scope: one org + workspace + source
 * (harness), and one or more session ids (a session and its canonical alias).
 */
export interface SearchScope extends SearchTenant {
  readonly source: string;
  readonly sessionIds: readonly string[];
}

/**
 * `exclude_session`: the adapter applies SearchQuery.excludeSessionIds. An
 * adapter that does not declare it may ignore the field, so a caller that
 * relies on exclusion must check for it before serving (the read API refuses
 * READ_API_SEARCH_PARTIAL_SESSIONS=skip at startup without it).
 *
 * `actor`: the adapter applies SearchQuery.actorName. Same rule: a caller must
 * check for it and refuse the filter when it is absent, never answer unfiltered.
 */
export type SearchFilter = "session" | "source" | "kind" | "project" | "since" | "until" | "exclude_session" | "actor";

export interface SearchQuery {
  readonly tenant: SearchTenant;
  readonly sessionId?: string;
  /**
   * No row of these sessions is returned, whatever the other filters say (a
   * query whose sessionId is listed here answers no rows). At most
   * MAX_EXCLUDED_SESSIONS ids; absent or empty excludes nothing. Applied only
   * by an adapter declaring the `exclude_session` filter.
   */
  readonly excludeSessionIds?: readonly string[];
  readonly source?: string;
  readonly kind?: string;
  readonly projectId?: string;
  /**
   * Exact `actorName` match: who wrote the event (message-origin.ts labels,
   * e.g. `human` for human-typed messages only). Applied only by an adapter
   * declaring the `actor` filter.
   */
  readonly actorName?: string;
  /** In exact mode, a literal substring. */
  readonly q?: string;
  readonly mode?: SearchMode;
  /** Inclusive lower bound, epoch ms. */
  readonly sinceMs?: number;
  /** Inclusive upper bound, epoch ms. */
  readonly untilMs?: number;
  readonly order: "asc" | "desc";
  readonly cursor?: SearchCursor;
  readonly limit: number;
  /** Return at most this many code points of content per hit. */
  readonly maxContentChars?: number;
}

export interface SearchPage {
  readonly hits: readonly SearchHit[];
  /** Present when another page may exist: pass it back as `cursor`. */
  readonly next?: SearchCursor;
}

export interface SearchIndexCapabilities {
  readonly backend: string;
  readonly relevance?: boolean;
  readonly filters: readonly SearchFilter[];
  /** q lengths (code points) the backend's text index prunes; shorter q may scan. */
  readonly minIndexedQueryChars: number;
  /**
   * immediate: an acknowledged upsert/delete is visible to the next query.
   * refresh: visible after the backend refresh interval unless the adapter
   * was configured to wait for refresh.
   */
  readonly readAfterWrite: "immediate" | "refresh";
  /** Erasure is complete (no matching row readable) when eraseScope resolves. */
  readonly synchronousErasure: boolean;
  /** Version-guarded upserts (an older version never replaces a newer row). */
  readonly versionedUpserts: boolean;
}

export interface SearchIndexHealth {
  readonly ok: boolean;
  /** A bounded code, never backend text: ok, unreachable, schema_missing, ... */
  readonly code: string;
}

export interface SearchCallContext {
  readonly signal?: AbortSignal;
  /**
   * Optional protected-deadline gate: the milliseconds left to the caller's absolute deadline. A backend checks it
   * immediately before EVERY request it sends (each retry and each index included, after signing and credential
   * waits) and refuses the request unsent unless its whole per-request timeout fits.
   */
  readonly requestGate?: () => number;
  /**
   * Optional per-hop timing (diagnostics only): a backend that sends requests names each hop as it starts, and
   * the caller times them on its own clock. Phases are fixed names, never data. A backend may ignore it.
   */
  readonly trace?: SearchTrace;
}

/**
 * The hops of one backend request, in order: credentials, sign, gate (the requestGate check), send (dispatch
 * until the response headers), body, parse; then done. `retry_wait` is a backoff sleep between attempts.
 * A failed hop is left open: the caller sees the hop it was in when it failed or its deadline fired.
 */
export const SEARCH_HOP_PHASES = ["credentials", "sign", "gate", "send", "body", "parse", "retry_wait", "done"] as const;
export type SearchHopPhase = typeof SEARCH_HOP_PHASES[number];
export interface SearchTrace {
  hop(phase: SearchHopPhase): void;
  /** The backend's own query time for a search it answered (OpenSearch `took`), whole ms. Optional. */
  took?(ms: number): void;
}

export interface SearchIndexAdapter {
  readonly id: string;
  readonly backend: string;
  capabilities(): SearchIndexCapabilities;
  /**
   * Create or verify the index's schema/mapping. An explicit operator or
   * migration step: no other call creates storage implicitly. Idempotent.
   */
  ensureSchema(context?: SearchCallContext): Promise<void>;
  /** Insert or replace rows (version-guarded). Batches up to MAX_UPSERT_BATCH. */
  upsert(docs: readonly SearchEventDocument[], context?: SearchCallContext): Promise<{ written: number }>;
  /** Remove exact rows (tenant + position) a reconcile found stale. */
  deleteEvents(
    tenant: SearchTenant,
    positions: readonly SearchPosition[],
    context?: SearchCallContext,
  ): Promise<{ deleted: number }>;
  /** Erasure: remove every row of the scope, at any ts. */
  eraseScope(scope: SearchScope, context?: SearchCallContext): Promise<void>;
  /**
   * Identities + fingerprints of the scope's rows with tsMs >= fromMs, in page
   * order. `truncated` is true when more than `limit` rows exist; a caller
   * must then not delete on the basis of this scan.
   */
  scanFingerprints(
    scope: SearchScope,
    options: { readonly fromMs: number; readonly limit: number },
    context?: SearchCallContext,
  ): Promise<{ rows: readonly SearchFingerprint[]; truncated: boolean }>;
  /**
   * Optional: one keyset page of the rows scanFingerprints returns, in the same page
   * order (tsMs, sessionId, source, machineId, kind, eventId ascending, code-point), so a
   * caller can walk a scope of any size without holding a single bounded read. `limit`
   * is 1..MAX_SCAN_PAGE. `after` is the last position of the previous page: the page
   * starts strictly after it. `next` is present when another page may exist (it is the
   * position of the last row returned; pass it back as `after`) and absent once the
   * scope is exhausted. A row written or deleted between pages may or may not be seen;
   * no row present for the whole walk is skipped or returned twice.
   */
  scanFingerprintsPage?(
    scope: SearchScope,
    options: { readonly fromMs: number; readonly limit: number; readonly after?: SearchPosition },
    context?: SearchCallContext,
  ): Promise<{ rows: readonly SearchFingerprint[]; next?: SearchPosition }>;
  query(query: SearchQuery, context?: SearchCallContext): Promise<SearchPage>;
  health(context?: SearchCallContext): Promise<SearchIndexHealth>;
}

export type SearchIndexErrorCode =
  | "invalid_argument"
  | "unsupported"
  | "unavailable"
  | "schema_missing"
  /** The schema exists but a setting the adapter relies on differs; never auto-corrected. */
  | "schema_mismatch"
  | "aborted";

/** Messages never contain content, credentials or backend error text. */
export class SearchIndexError extends Error {
  constructor(
    readonly code: SearchIndexErrorCode,
    readonly retryable = false,
    /** A bounded detail code (e.g. an HTTP status class), never backend text. */
    readonly detail?: string,
  ) {
    super(`search index: ${code}${detail ? ` (${detail})` : ""}`);
    this.name = "SearchIndexError";
  }
}

const ID_MAX = 512;

function nonEmpty(value: unknown, max = ID_MAX): value is string {
  return typeof value === "string" && value.length > 0 && value.length <= max;
}

export function assertTenant(tenant: SearchTenant): void {
  if (!tenant || !nonEmpty(tenant.orgId) || !nonEmpty(tenant.workspaceId)) {
    throw new SearchIndexError("invalid_argument");
  }
}

export function assertPosition(position: SearchPosition): void {
  if (
    !position ||
    !Number.isSafeInteger(position.tsMs) ||
    !nonEmpty(position.sessionId) ||
    !nonEmpty(position.source) ||
    typeof position.machineId !== "string" ||
    position.machineId.length > ID_MAX ||
    !nonEmpty(position.kind) ||
    !nonEmpty(position.eventId)
  ) {
    throw new SearchIndexError("invalid_argument");
  }
}

export function assertDocument(doc: SearchEventDocument): void {
  assertTenant(doc);
  assertPosition(doc);
  if (
    typeof doc.content !== "string" ||
    typeof doc.taskTitle !== "string" ||
    typeof doc.fingerprint !== "string" ||
    !Number.isSafeInteger(doc.version) ||
    doc.version < 0 ||
    !Array.isArray(doc.tags) ||
    !Array.isArray(doc.filesTouched)
  ) {
    throw new SearchIndexError("invalid_argument");
  }
}

export function assertScope(scope: SearchScope): void {
  assertTenant(scope);
  if (
    !nonEmpty(scope.source) ||
    !Array.isArray(scope.sessionIds) ||
    scope.sessionIds.length === 0 ||
    scope.sessionIds.length > 16 ||
    !scope.sessionIds.every((id) => nonEmpty(id))
  ) {
    throw new SearchIndexError("invalid_argument");
  }
}

/** The options of scanFingerprintsPage: a safe-integer floor, a page size in 1..MAX_SCAN_PAGE, a valid `after`. */
export function assertScanPage(options: { readonly fromMs: number; readonly limit: number; readonly after?: SearchPosition }): void {
  if (!options || !Number.isSafeInteger(options.fromMs) || !Number.isInteger(options.limit) || options.limit < 1 || options.limit > MAX_SCAN_PAGE) {
    throw new SearchIndexError("invalid_argument");
  }
  if (options.after !== undefined) assertPosition(options.after);
}

export function assertQuery(query: SearchQuery): void {
  assertTenant(query.tenant);
  if (!Number.isInteger(query.limit) || query.limit < 1 || query.limit > MAX_PAGE_LIMIT) {
    throw new SearchIndexError("invalid_argument");
  }
  if (query.order !== "asc" && query.order !== "desc") throw new SearchIndexError("invalid_argument");
  if (query.q !== undefined && (typeof query.q !== "string" || query.q.length === 0 || [...query.q].length > MAX_QUERY_CHARS)) {
    throw new SearchIndexError("invalid_argument");
  }
  if (query.mode !== undefined && query.mode !== "exact" && query.mode !== "relevance") {
    throw new SearchIndexError("invalid_argument");
  }
  if (query.mode === "relevance" && !query.q?.trim()) throw new SearchIndexError("invalid_argument");
  if (query.cursor && (query.mode === "relevance" ? !validSearchScore(query.cursor.score) : query.cursor.score !== undefined)) {
    throw new SearchIndexError("invalid_argument");
  }
  for (const id of [query.sessionId, query.source, query.kind, query.projectId, query.actorName]) {
    if (id !== undefined && !nonEmpty(id)) throw new SearchIndexError("invalid_argument");
  }
  const excluded = query.excludeSessionIds;
  if (excluded !== undefined && (!Array.isArray(excluded) || excluded.length > MAX_EXCLUDED_SESSIONS || !excluded.every((id) => nonEmpty(id)))) {
    throw new SearchIndexError("invalid_argument");
  }
  for (const bound of [query.sinceMs, query.untilMs]) {
    if (bound !== undefined && !Number.isSafeInteger(bound)) throw new SearchIndexError("invalid_argument");
  }
  if (query.maxContentChars !== undefined && (!Number.isInteger(query.maxContentChars) || query.maxContentChars < 0)) {
    throw new SearchIndexError("invalid_argument");
  }
  if (query.cursor !== undefined) assertPosition(query.cursor);
}

/** Code-point comparison (equals UTF-8 byte order, unlike JS `<` on UTF-16). */
export function compareCodePoints(a: string, b: string): number {
  const ai = a[Symbol.iterator]();
  const bi = b[Symbol.iterator]();
  for (;;) {
    const x = ai.next();
    const y = bi.next();
    if (x.done || y.done) return x.done === y.done ? 0 : x.done ? -1 : 1;
    const d = x.value.codePointAt(0)! - y.value.codePointAt(0)!;
    if (d !== 0) return d < 0 ? -1 : 1;
  }
}

/** Ascending page-order comparison of two positions. */
export function comparePositions(a: SearchPosition, b: SearchPosition): number {
  if (a.tsMs !== b.tsMs) return a.tsMs < b.tsMs ? -1 : 1;
  for (const k of ["sessionId", "source", "machineId", "kind", "eventId"] as const) {
    const c = compareCodePoints(a[k], b[k]);
    if (c !== 0) return c;
  }
  return 0;
}

export function positionOf(row: SearchPosition): SearchPosition {
  return {
    tsMs: row.tsMs,
    sessionId: row.sessionId,
    source: row.source,
    machineId: row.machineId,
    kind: row.kind,
    eventId: row.eventId,
  };
}

export function validSearchScore(score: unknown): score is number {
  return typeof score === "number" && Number.isFinite(score) && score >= 0 && score <= 3.4028234663852886e38;
}

export function compareSearchCursors(a: SearchCursor, b: SearchCursor, order: SearchQuery["order"]): number {
  if (a.score !== b.score) return (b.score ?? 0) - (a.score ?? 0);
  return (order === "asc" ? 1 : -1) * comparePositions(a, b);
}

export function searchCursorOf(row: SearchPosition & Pick<SearchCursor, "score">): SearchCursor {
  return { ...positionOf(row), ...(row.score === undefined ? {} : { score: row.score }) };
}

/** The q semantics of current exact mode (reference oracle). */
export function matchesQuery(doc: Pick<SearchEventDocument, "content" | "taskTitle">, q: string): boolean {
  const needle = q.toLowerCase();
  const prefix = truncateContent(doc.content, SEARCH_CONTENT_CHARS);
  return prefix.toLowerCase().includes(needle) || doc.taskTitle.toLowerCase().includes(needle);
}

export function truncateContent(content: string, maxChars: number | undefined): string {
  if (maxChars === undefined) return content;
  if (content.length <= maxChars) return content;
  let offset = 0;
  let count = 0;
  for (const point of content) {
    if (count === maxChars) return content.slice(0, offset);
    offset += point.length;
    count++;
  }
  return content;
}
