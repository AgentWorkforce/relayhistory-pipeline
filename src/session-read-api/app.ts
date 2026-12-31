import { BriefSummaryError, briefSummaryResponse, summaryActivityDays, type BriefSummary } from "./brief-summary.ts";
import { SummaryFallbackError, sessionSummaryBody, type SummaryFallback } from "./summary-fallback.ts";
/**
 * The session read API: an API-compatible subset of relayhistory's /v1 read
 * contract (packages/relayhistory/src/routes/recall.ts), served from ClickHouse
 * `transcript_events` with Supabase for erasure and the history floor.
 *
 * Phase A routes (sessions-pipeline-cloud:hosted-ops/preserved/runbooks/sessions-prod-session-read-api.md):
 *   GET /v1/sessions/:id/events     session replay page
 *   GET /v1/events?session=…        in-session reads (q, since, until, kind)
 *   GET /v1/events?q=…              workspace transcript search
 *
 * Anything this backend cannot answer exactly is `501 unsupported_by_backend`
 * with a `reason`, never a best-effort answer: the caller (Cloud) falls back
 * to relayhistory for it during the transition. A 501 is only ever the answer
 * to a FIRST page (no cursor), where the caller can still fall back cleanly.
 * Once this backend has issued a cursor, the caller cannot restart elsewhere
 * without duplicating pages, so:
 *
 *   - A partial session (`needs_full = 1`) is checked when pagination starts.
 *     A cursor continues the read that check admitted.
 *   - The self-host Postgres service can replay an explicitly named older
 *     session from verified canonical objects. These pages recheck readiness
 *     and bind their cursor to the source generation; workspace search keeps
 *     its retention floor.
 *   - A search page that reaches the history floor is a terminal 200 with a
 *     `continuation` (CONTINUATION below): the rows from the floor up, and
 *     where the existing backend must continue strictly below it.
 *
 * Directory routes (P3b, docs in src/session-read-api/directory.ts):
 *   GET /v1/sessions                session list without `q`, from the Supabase directory;
 *                                   opt-in includeShortSummary=recorded adds shortSummary and
 *                                   shortSummaryGeneratedAt (READ_API_LIST_SHORT_SUMMARY_ENABLED=true,
 *                                   deps.listShortSummary; otherwise 501 param_includeShortSummary);
 *                                   opt-in includeReadiness=true adds eventsReady and eventsProjectedAt,
 *                                   readyOnly=true keeps only search-projection-ready rows (in SQL)
 *                                   (READ_API_LIST_READINESS_ENABLED=true, deps.listReadiness; otherwise
 *                                   501 param_includeReadiness / param_readyOnly)
 *   GET /v1/sessions/activity       sessions per UTC day without `q` (span semantics)
 *   GET /v1/sessions/summaries/activity  ready native summaries per UTC day (counts only;
 *                                   brief-summary.ts, migration 20261105056000)
 *   GET /v1/sessions/summaries/search  sessions whose title or scrubbed short summary contains q:
 *                                   ClickHouse session_brief_documents candidates, hydrated from the
 *                                   directory (READ_API_SUMMARY_SEARCH_ENABLED=true; otherwise 501), or
 *                                   the directory query alone (READ_API_SUMMARY_SEARCH_BACKEND=postgres)
 *   GET /v1/sessions/users          per-user session counts (one aggregate, migration 20261105057000)
 * Both answer 501 `directory_workspace_not_enabled` unless the token's workspace is on
 * READ_API_DIRECTORY_WORKSPACES (the canary allowlist; unset = none), and 501
 * `directory_not_migrated` until migration 20261105034000 is applied. Never Neon.
 *   GET /v1/sessions/:id/timing     recorded timing from the session's canonical S3 objects
 *                                   (session-timing-source.ts, timing.ts), same allowlist.
 *   GET /v1/sessions/:id/turns      the relay session journal from canonical S3 (legacy
 *   GET /v1/sessions/:id/metadata   export + live turns: session-turns-source.ts), same allowlist.
 *   GET /v1/sessions/output         Output from the output facts (output-backend.ts: ClickHouse by
 *                                   default, the self-host Postgres facts with
 *                                   READ_API_OUTPUT_BACKEND=postgres), off unless
 *                                   READ_API_OUTPUT_ENABLED=1 (deps.output), same allowlist; 501
 *                                   until the workspace's backfill watermark exists.
 *   GET /v1/digest/daily            the daily digest from the output facts (digest-backend.ts,
 *                                   READ_API_DIGEST_BACKEND) + the directory, narrative from the
 *                                   Supabase cache / narrative Worker (digest-narrative.ts), off
 *                                   unless READ_API_DIGEST_ENABLED=1 (deps.digest), same allowlist.
 *   GET /v1/coordination/overlaps   deterministic overlap findings from those same facts, off
 *                                   unless READ_API_COORDINATION_OVERLAPS_ENABLED=true, same
 *                                   auth, workspace/project scope, readiness and allowlist.
 *   GET /v1/session-intel/workspace the Session Intelligence workspace view (alerts, status,
 *                                   handoffs, coverage), off unless READ_API_SESSION_INTEL_ENABLED
 *                                   =true (501 `session_intel_disabled`); the advisories' auth and canary.
 *   GET /v1/sessions/titles        cached brief titles of up to 100 `key=<source>:<sessionId>`
 *                                   keys, from Supabase session_briefs (brief-titles.ts). Its
 *                                   own allowlist, READ_API_BRIEF_TITLES_WORKSPACES (unset = none,
 *                                   "*" = all): 501 `brief_titles_workspace_not_enabled`, and 501
 *                                   `brief_titles_not_migrated` until 20261105043000 is applied.
 *
 * Self-host routes (RELAYHISTORY_SELFHOST_READ_API=true only; selfhost.ts; unregistered when off):
 *   POST /v1/cli/login              relaycontrol `sh_at_` token in the body, introspected; answers
 *                                   that same token as the access token (pass-through, no minting)
 *   GET /v1/sessions/:id/catalog    catalog, children and commit links from canonical S3
 *
 *   GET  /v1/sessions/:id/analysis  relayhistory's session analysis (lane F1) from migration
 *   POST /v1/sessions/:id/analysis  20261105046000 and its S3 result objects; same allowlist;
 *                                   POST needs `rth:sync` and the admission principal.
 *
 * Auth: a RelayAuth assertion JWT minted for THIS service's origin with scope
 * `rth:read` (verifyAgentRelayToken: RS256, JWKS, issuer, exact audience).
 * Org and workspace come only from the verified claims.
 */
import { Hono, type Context } from "hono";
import { captureSafely, type AnalyticsPort } from "../shared/analytics.ts";
import { bodyLimit } from "hono/body-limit";
import { ClickHouseError, type ClickHouseClient } from "../session-pipeline/vendor/search-index/clickhouse.ts";
import { SearchIndexError } from "@rhc/search-index/contracts.ts";
import type { SearchServiceBinding } from "../session-pipeline/search-adapter.ts";
import { CursorError, decodeBackendCursor, decodeCursor, decodeRelevanceCursor, relevanceFingerprint } from "./cursor.ts";
import { TenantMismatchError, keyOf, partialSessions, partialSessionsInWorkspace, partialSessionsState, readBufferedEventPage, readEventPage, type Liveness, DeadlineTimeoutError } from "./page.ts";
import type { EventQuery } from "./queries.ts";
import { CanonicalReadError, canonicalReasonCodeFields, type CanonicalIdentity } from "./canonical.ts";
import { LiveBusy, LiveResync, type LiveTail } from "./live-tail.ts";
import { LIVE_STALLED_MS, liveBody, liveFrames, type LiveLease, type LiveSlots, type LiveStats } from "./live-stream.ts";
import { CANONICAL_CURSOR_PREFIX, CANONICAL_SOURCE_MISSING, canonicalEventPage, type CanonicalEventsDeps } from "./canonical-events.ts";
import { AnalysisReadError, admitResponse, assembleAnalyses, type AdmitRpc, type ReadRpc } from "../session-analysis/read.ts";
import type { StoredAnalysisResult } from "../session-analysis/processor.ts";
import { timingFromCanonical, type CanonicalRows } from "./session-timing-source.ts";
import { TimingInputError } from "./timing.ts";
import { EvidenceRequestError, readBabysitterEvidence, type EvidenceDeps } from "./babysitter-evidence.ts";
import { SESSION_SOURCES_MAX, type SessionSources } from "./session-sources.ts";
import type { SessionShareCheck } from "./session-share-check.ts";
import type { SessionShareTranscript } from "./session-share-transcript.ts";
import { MAX_TURN_HARNESSES, TurnsInputError, mergeTurnRows, metadataResponse, turnRows, turnsResponse, type HarnessState } from "./session-turns-source.ts";
import { clickhouseOutputBackend, type OutputBackend } from "./output-backend.ts";
import { clickhouseDigestBackend, type DigestBackend } from "./digest-backend.ts";
import { COORDINATION_EVIDENCE_LOOKBACK_MS, clickhouseCoordinationBackend, type CoordinationBackend } from "./coordination-backend.ts";
import { detectCoordination } from "../../packages/coordination-detect/src/index.ts";
import { ADVISORIES_CONTRACT, ADVISORIES_INSTANCE_CONTRACT, advisoryItem, type AdvisoriesSource } from "./coordination-advisories.ts";
import { SessionIntelUnsupported, workspaceView, type SessionIntelSource } from "./session-intel-workspace.ts";
import {
  WorkGroupsCursorError,
  WorkGroupsNotConfigured,
  workGroupsView,
  type WorkGroupsSource,
} from "./work-groups.ts";
import {
  SESSION_VISIBILITY_BODY_MAX_BYTES,
  SESSION_VISIBILITY_MAX_REFS,
  SESSION_VISIBILITY_PATH,
  type SessionVisibilityRef,
  type SessionVisibilitySource,
} from "./session-visibility.ts";
import { MESSAGE_ORIGINS, isMessageOrigin, type MessageOrigin } from "../../packages/pipeline/src/lib/pipeline/message-origin.ts";
import { READ_SETTINGS } from "./queries.ts";
import {
  SUMMARY_SCHEMA_MISSING_CODES,
  SUMMARY_SEARCH_DEFAULT_LIMIT,
  SUMMARY_SEARCH_MAX_LIMIT,
  SUMMARY_SEARCH_MIN_CHARS,
  buildSummarySearchQuery,
  summaryMatches,
  type SummaryCandidateRow,
} from "./clickhouse/summary-search-query.ts";
import { normalizeSummarySearchQ, searchSummariesPostgres } from "./postgres/summary-search.ts";
import { DigestInputError, resolveDayWindow } from "./day-window.ts";
import { DIGEST_OMITTED_FIELDS, DigestDirectoryUnavailable, computeStatsHash } from "./digest-query.ts";
import { resolveDigestNarrative, type DigestNarrativeDeps } from "./digest-narrative.ts";
import {
  DIRECTORY_LIST_MAX_LIMIT,
  DIRECTORY_USERS_MAX,
  DirectoryError,
  activityDates,
  activityDays,
  decodeCompositeListCursor,
  decodeListCursor,
  decodeQueryCursor,
  decodeReadyListCursor,
  directoryPage,
  encodeCompositeListCursor,
  LIST_CURSOR_PREFIX,
  QUERY_CURSOR_PREFIX,
  sessionFromDirectoryRow,
  sessionUsersPage,
  type BufferedListCursor,
  type DirectoryCursor,
  type Directory,
  type DirectoryListArgs,
  type DirectoryListRow,
  type DirectoryListMetadata,
} from "./directory.ts";
import { droppedTotal, type BufferedSearchGate } from "./buffered-search-gate.ts";
import { parseSessionQuery, queryFingerprint, type SessionQueryTerms } from "./list-query.ts";
import {
  BUFFERED_HEADER,
  BUFFERED_IDS_HEADER,
  BUFFERED_LIST_MAX_LIMIT,
  BufferedFenced,
  fenceSubtype,
  BufferedTooLarge,
  bufferedIdsHeader,
  bufferedSessionSummary,
  cursorTsKey,
  mergeListPage,
  readOwnerBufferedList,
  readOwnerBufferedEvents,
  readOwnerBufferedTurns,
  readOwnerBufferedTurnSources,
  BufferedProjectionFailed,
  type BufferedScope,
  type BufferedSessionRow,
  type OwnerBufferedDeps,
  type UnverifiedBeforeCandidate,
  OwnerBufferedPhaseTimer,
  type OwnerBufferedReadOptions,
} from "./owner-buffered.ts";
import { BRIEF_TITLES_MAX_KEYS, BriefTitlesError, briefTitleEntries, type BriefTitleKey, type BriefTitles } from "./brief-titles.ts";
import {
  CatalogInputError,
  EMPTY_CATALOG,
  LOGIN_MAX_BODY_BYTES,
  LOGIN_MAX_TTL_MS,
  LoginBodyError,
  catalogFromCanonical,
  parseLoginBody,
  type SelfhostDeps,
} from "./selfhost.ts";
import { registerSelfIssuedRoutes, type SelfIssuedDeps } from "./self-issued.ts";
import { registerRelayfactsRoutes, type Relayfacts } from "./relayfacts.ts";

/**
 * The only scopes POST /v1/cli/login advertises (next to LOGIN_MAX_TTL_MS, selfhost.ts). This backend
 * has no write routes, so a client holding `rth:sync` must not believe sync is available here;
 * relaycontrol refuses mode=sync when the login reply lacks `rth:sync`.
 */
const SERVED_SCOPES = ["rth:read"] as const;
/** Pattern A (SelfhostDeps.syncServed): the self-host ingest edge serves sync for this origin. */
const SERVED_SCOPES_WITH_SYNC = ["rth:read", "rth:sync"] as const;

export interface VerifiedIdentity {
  userId: string;
  orgId: string;
  workspaceId: string;
  scopes: string[];
}

/** What the request claims, for verifiers that bind it (relaycontrol introspection). Never identity. */
export interface VerifyRequest {
  /** The single `workspace=` query value, when given exactly once. */
  workspace?: string;
}

export type Verifier = (bearer: string, request?: VerifyRequest) => Promise<VerifiedIdentity>;

export class AuthError extends Error {
  constructor(readonly status: 401 | 403 | 503, readonly code: string, message: string) {
    super(message);
    this.name = "AuthError";
  }
}

export interface ReadApiDeps {
  /** Self-host SESSION_ERASE_FENCE_ENFORCED=1 only; pre/post IO gate for exact session routes. */
  operatorErased?: (key: { orgId: string; workspaceId: string; source: string; sessionId: string }) => Promise<boolean>;
  verify: Verifier;
  ch?: ClickHouseClient;
  adapter?: SearchServiceBinding;
  liveness: Liveness;
  /** Epoch ms from which ClickHouse holds complete history; 0 = complete. */
  completeSinceMs: number;
  log?: (fields: Record<string, unknown>) => void;
  /**
   * Product analytics (src/shared/analytics.ts): one `session_read.request_completed` per /v1 request
   * whose bearer verified (route pattern, outcome, latency bucket, the verified org/workspace). Absent =
   * none. Captured after the answer is final; a sink can never change or fail the response.
   */
  analytics?: AnalyticsPort;
  timeoutMs?: number;
  /**
   * READ_API_LAGGING_AS_COMPLETE (self-host service only, lambda.ts laggingAsComplete): the max age in ms of a
   * certified lag-safe complete pass that may answer for a session whose pointers moved since (page.ts PageDeps).
   */
  laggingMaxAgeMs?: number;
  /** The Supabase directory (list, activity); absent = those routes answer 501. */
  directory?: Directory;
  /** READ_API_DIRECTORY_WORKSPACES: workspaces the directory routes serve; "*" = all. Absent/empty = none. */
  directoryWorkspaces?: ReadonlySet<string> | "*";
  /** Cached brief titles (brief-titles.ts); absent = GET /v1/sessions/titles answers 501. */
  briefTitles?: BriefTitles;
  /**
   * The self-host service always; the hosted Lambda entry only with READ_API_BRIEF_SUMMARY_ENABLED=true
   * (exactly "true"). Absence refuses summary reads (501 `summary_not_configured`). Uses directory
   * workspace admission.
   */
  briefSummary?: BriefSummary;
  /**
   * READ_API_SUMMARY_FALLBACK_ENABLED=true (exactly "true"; read Worker or self-host service): GET
   * /v1/sessions/:id/summary also serves Bob Costas's encrypted summary objects
   * (summary-fallback.ts): kind=short when there is no native brief, and kind=long. Every
   * response then carries an outer `provenance` (the inner `summary` keys never change).
   * Absent = the route is byte-identical to before (kind=long is 501 `summary_kind`). Needs `briefSummary` too: its SQL is the fallback's authority.
   */
  summaryFallback?: SummaryFallback;
  /**
   * READ_API_RELAYFACTS_ENABLED=true (exactly "true"), on every entry: GET /v1/relayfacts
   * and /v1/relayfacts/:topic (relayfacts.ts). Absent, both answer 501
   * `relayfacts_disabled`. Uses directory workspace admission (the `relayfacts` canary).
   */
  relayfacts?: Relayfacts;
  /**
   * READ_API_LIST_SHORT_SUMMARY_ENABLED=true (exactly "true"): GET /v1/sessions serves the opt-in
   * includeShortSummary=recorded (shortSummary, shortSummaryGeneratedAt). Not true = the param is a
   * 501 `param_includeShortSummary`; without the param the list shape is unchanged either way.
   */
  listShortSummary?: boolean;
  /**
   * READ_API_LIST_READINESS_ENABLED=true (exactly "true"): GET /v1/sessions serves the opt-ins
   * includeReadiness=true (eventsReady, eventsProjectedAt) and readyOnly=true (only rows whose search
   * projection is ready, filtered in SQL before the keyset and limit), through the 062200 readiness
   * functions. Not true = either param, with any value, is a 501 `param_includeReadiness` /
   * `param_readyOnly`; without both params the list is the pre-readiness one either way (same
   * functions, SQL, rows and cursors).
   */
  listReadiness?: boolean;
  /**
   * READ_API_SUMMARY_SEARCH_ENABLED=true (exactly "true"): GET /v1/sessions/summaries/search finds
   * sessions whose title or scrubbed short summary contains `q`, with ClickHouse
   * `session_brief_documents` as candidate discovery and the directory as the authority
   * (clickhouse/summary-search-query.ts). Needs the ClickHouse binding and the directory. Not
   * true = 501 `summary_search_not_configured`; nothing else changes.
   */
  summarySearch?: boolean;
  /**
   * READ_API_SUMMARY_SEARCH_BACKEND=postgres (self-host service only): with summarySearch, the route
   * reads the directory query instead of ClickHouse (postgres/summary-search.ts) and needs no
   * ClickHouse binding. Absent: the ClickHouse path, byte for byte.
   */
  summarySearchBackend?: "postgres";
  /**
   * READ_API_SESSION_SOURCES_ENABLED=true (exactly "true"): GET /v1/sessions/:sessionId/sources
   * lists the harnesses holding a live pointer row for the session id (session-sources.ts).
   * Absent = 501 `sources_not_configured`; nothing else changes.
   */
  sessionSources?: SessionSources;
  /**
   * READ_API_SESSION_SHARE_CHECK_ENABLED=true with INGEST_LEDGER=sql (self-host service only):
   * GET /v1/sessions/:sessionId/share-check. Absent = 501 `share_check_not_configured`.
   */
  sessionShareCheck?: SessionShareCheck;
  /**
   * READ_API_SESSION_SHARE_TRANSCRIPT_ENABLED=true (self-host service with canonical objects only):
   * GET /v1/sessions/:sessionId/share-transcript. Absent = 501 `share_transcript_not_configured`.
   */
  sessionShareTranscript?: SessionShareTranscript;
  /**
   * MESSAGE_ORIGIN_LABELS_ENABLED=true (exactly "true"): GET /v1/events serves `origin=`
   * (who wrote the event, message-origin.ts). Not true = 501 `param_origin`. A served
   * page carries `X-Sessions-Read-Origin: <label>`; a client must treat a page without
   * it (an older reader, or another backend) as unfiltered.
   */
  messageOrigin?: boolean;
  /** READ_API_BRIEF_TITLES_WORKSPACES (parseDirectoryWorkspaces syntax): "*" = all. Absent/empty = none. */
  briefTitleWorkspaces?: ReadonlySet<string> | "*";
  /** Session timing from canonical S3 (session-timing-source.ts); absent = 501 `timing_not_configured`. */
  timing?: TimingDeps;
  /** Relay session turns and metadata from canonical S3 (session-turns-source.ts); absent = 501 `turns_not_configured`. */
  turns?: TurnsDeps;
  /** Session analysis (lane F1, migration 20261105046000); absent = 501 `analysis_not_configured`. */
  analysis?: AnalysisDeps;
  /**
   * READ_API_OUTPUT_ENABLED=1: serve GET /v1/sessions/output from `backend`
   * (output-backend.ts), or, without one, the ClickHouse facts (clickhouse/output-query.ts)
   * with `ch`. Absent, or neither a backend nor `ch` = 501 `output_not_configured`.
   */
  output?: { enabled: true; backend?: OutputBackend };
  /**
   * READ_API_DIGEST_ENABLED=1: serve GET /v1/digest/daily from `backend` (digest-backend.ts),
   * or, without one, the ClickHouse facts with `ch`, plus `directory`; the narrative from
   * `cache` and the service-bound `generator`. Absent, or neither a backend nor `ch` = 501
   * `digest_not_configured`.
   */
  digest?: DigestNarrativeDeps & { backend?: DigestBackend };
  /** READ_API_COORDINATION_OVERLAPS_ENABLED=true: on-request deterministic findings. */
  coordination?: { enabled: boolean; backend?: CoordinationBackend };
  /**
   * READ_API_COORDINATION_ADVISORIES_ENABLED=true (coordination-advisories.ts): GET
   * /v1/coordination/advisories and POST /v1/coordination/advisories/:advisoryId/ack. Absent or not
   * enabled: both answer the standard 501 `unsupported_by_backend` envelope with reason
   * `advisories_disabled`, and nothing is read or written.
   */
  coordinationAdvisories?: { enabled: boolean; source: AdvisoriesSource };
  /**
   * READ_API_SESSION_INTEL_ENABLED=true (session-intel-workspace.ts): GET /v1/session-intel/workspace, the
   * workspace's Session Intelligence view (contract session-intel-workspace/1), with `directory`. Absent or not
   * enabled: the standard 501 `unsupported_by_backend` envelope with reason `session_intel_disabled`, and nothing
   * is read.
   */
  sessionIntel?: { enabled: boolean; source: SessionIntelSource };
  /**
   * READ_API_WORK_GROUPS_ENABLED=true: GET /v1/session-intel/work-groups. The SQL source applies
   * current person-level visibility before forming counts; cursorKey authenticates the frozen traversal.
   * `workspaces` is a route-specific allowlist, separate from the shared directory canary. Absent/empty denies all.
   * Absent or not enabled = 501 `work_groups_disabled`; missing source/key = 404 not configured.
   */
  workGroups?: {
    enabled: boolean;
    source: WorkGroupsSource;
    workspaces?: ReadonlySet<string> | "*";
    cursorKey?: string;
    now?: () => number;
    cursorTtlMs?: number;
  };
  /**
   * READ_API_SESSION_VISIBILITY_ENABLED=true: POST /v1/sessions/visibility. The SQL reader applies
   * the same current-person directory membership boundary as work groups. The work-groups route
   * allowlist is deliberately shared; absent/empty denies all.
   */
  sessionVisibility?: {
    enabled: boolean;
    source: SessionVisibilitySource;
    workspaces?: ReadonlySet<string> | "*";
  };
  /**
   * READ_API_ADVISORY_NOTIFY_ROWS, parsed (advisory-priority.ts parseAdvisoryNotifyRows): the (kind, urgency) rows
   * whose advisories carry `notifyEligible: true` on both advisory routes. Absent = empty: none.
   */
  advisoryNotifyRows?: ReadonlySet<string>;
  /**
   * READ_API_ADVISORY_PRIORITY_ENABLED (exactly "true"): advisory items and workspace alerts carry `priority`,
   * `notifyEligible` (and on the advisories GET `delivery`). The advisories source gets the same switch for its v2
   * ordering. Absent or false: both routes answer exactly as before M3-7.
   */
  advisoryPriority?: boolean;
  /**
   * READ_API_ADVISORY_INSTANCE_ENABLED (exactly "true"; 062220): the advisories GET reads pending_for_v3 and answers
   * contract "advisories/v3" with each item's `incarnation` (null on a legacy row); the ack POST also accepts
   * `incarnation` and then acks that instance through ack_v2 (200 {result: "acked" | "already_acked"}, 404 no match).
   * Absent or false: both routes answer exactly as before (contract coordination-advisories/1, no incarnation, ack v1).
   */
  advisoryInstance?: boolean;
  /** Service-only verified canonical object reads for exact sessions outside search retention. */
  canonicalEvents?: CanonicalEventsDeps;
  /**
   * GET /v1/sessions/:sessionId/live (live-stream.ts): the session's newest activity as server-sent
   * events, read from its canonical S3 manifests as they advance. The self-host service always wires
   * it when it has a Locker; absent = 501 `live_not_configured`.
   */
  live?: { tail(identity: CanonicalIdentity, maxContent?: number): LiveTail; slots: LiveSlots; stalledMs?: number };
  /**
   * READ_API_CANONICAL_EVENTS_HOSTED=true (exactly "true", the hosted Worker only): GET
   * /v1/sessions/:sessionId/events serves a session older than `completeSinceMs` from the
   * `canonicalEvents` objects for a workspace on `workspaces` (READ_API_CANONICAL_EVENTS_WORKSPACES,
   * parseDirectoryWorkspaces syntax; empty = none). Without `source` the one live source is resolved
   * through `sources` (fenced sources dropped first where an operator fence is bound); more than one
   * = 501 `events_canonical_source_ambiguous`, none = the route as without the flag (404 when every
   * source was fenced). Under this dep, for an allowlisted workspace, a cursor from the other
   * backend, or a canonical generation that moved under an object cursor, is a 409
   * `cursor_backend_transition`. Ignored with `selfhost`.
   * Absent: the route answers exactly as before (docs/session-read-api-design.md).
   */
  canonicalEventsHosted?: { workspaces: ReadonlySet<string> | "*"; sources: SessionSources };
  /** Babysitter evidence reader (babysitter-evidence.ts); absent = 501 `delivery_records_not_configured`. */
  babysitter?: EvidenceDeps;
  /**
   * READ_API_BUFFERED_SEARCH_GATE=on: the per-hit R2 privacy gate (buffered-search-gate.ts) on
   * every ClickHouse event page. Absent (the default, and always on the Lambda) = event pages
   * serve canonical rows only (`origin = 'canonical'`; queries.ts OriginMode), never a buffered row.
   * Requires the ClickHouse binding.
   */
  bufferedSearchGate?: BufferedSearchGate;
  /**
   * Owner-only buffered reads (owner-buffered.ts), RELAYHISTORY_READ_OWNER_BUFFERED. Consulted
   * only when `enabled === true`; otherwise every route behaves exactly as without it. Every
   * buffered response passes the HISTORY_CONTROL_HEAD authority gate; no request header is
   * ever an authority.
   */
  ownerBuffered?: OwnerBufferedDeps;
  /**
   * RELAYHISTORY_SELFHOST_READ_API=true only (selfhost.ts): registers POST /v1/cli/login and
   * GET /v1/sessions/:id/catalog. Absent = neither route exists and nothing else changes.
   */
  selfhost?: SelfhostDeps;
  /** READ_API_AUTH_MODE=self_issued only (self-issued.ts): the token routes. Absent = none exist. */
  selfIssued?: SelfIssuedDeps;
  /**
   * Service entry with the canonical store only: `includeMessageId=true` on session events, filled from the
   * session's canonical objects. Absent: the parameter keeps its 501, so the Lambda and Worker are unchanged.
   */
  eventMessageIds?: Pick<TurnsDeps, "source" | "deadlineMs">;
  /**
   * READ_API_SESSION_QUERY=true: `q` (and `search=metadata` with it) on GET /v1/sessions and
   * GET /v1/sessions/activity, parsed by list-query.ts and answered from the directory's query
   * functions (migration 20261105046010). Absent/false: both keep their 501 `param_q`, unchanged.
   */
  sessionQuery?: boolean;
  /**
   * READ_API_SEARCH_PARTIAL_SESSIONS=skip: a workspace search answers from the index while a
   * session of its workspace is partial, leaves out the partial sessions' rows, and names them in
   * `incomplete` (and the X-Sessions-Read-Incomplete header), on every page. Absent/false: the 501
   * `session_partial` / `session_partial_unbounded`, unchanged. A session-scoped read is never
   * affected. Wired by the self-host service only (lambda.ts searchSkipsPartialSessions).
   */
  searchSkipsPartialSessions?: boolean;
  /**
   * READ_API_SESSION_PARTIAL_RETRYABLE=true: the FIRST page of a session-scoped read of a partial
   * session (GET /v1/sessions/:sessionId/events, canonical first page included, and GET
   * /v1/events?session=) answers 503 `backend_unavailable`, reason `session_partial`,
   * `Retry-After: 60`, instead of the 501. There is no staleness bound: the session may stay partial,
   * so clients must cap their retries. Workspace search, `session_partial_unbounded` and the
   * canonical cursor-page recheck keep the 501. Absent/false: the 501, unchanged. Wired by the
   * self-host service only (lambda.ts sessionPartialRetryable).
   */
  sessionPartialRetryable?: boolean;
  /**
   * READ_API_SESSION_OPEN_CANONICAL=true (config.ts; wired by the self-host service only, with `canonicalEvents`
   * and the session's workspace on `directoryWorkspaces`): GET /v1/sessions/:sessionId/events with `source`
   * (self-host service only, with `sessionSources` required at startup) answers GET /v1/sessions/:id/events for a
   * directory-covered workspace from the session's canonical objects only, whatever the search backend, the
   * session's age or the index's state: a covered open never asks the search index. Without `source` the one live
   * source is resolved from its pointer rows on every page (a canonical cursor re-resolves). Explicit outcomes, never
   * an index fallback: no live source = 404 `session_source_missing`; several = 409 `session_source_ambiguous` (name
   * `source`); a canonical read that cannot answer (deadline, size, a missing object) = 503 with Retry-After, after a
   * fence check (a fence that committed meanwhile is a 404). A canonical cursor follows the session as it grows
   * (canonical-events.ts followGeneration); a legacy index cursor stays on the index. Absent: unchanged.
   */
  sessionOpenCanonical?: boolean;
  /** READ_API_CORS_ALLOWED_ORIGINS, service entry only: exact origins GET read routes answer CORS for. Absent/empty = no CORS. */
  corsAllowedOrigins?: ReadonlySet<string>;
}

export interface AnalysisDeps {
  /** sessions.analysis_read_v1 as the read role, tenant-bound. */
  read(identity: VerifiedIdentity, sessionId: string): Promise<ReadRpc>;
  /** sessions.analysis_request_v1 as the separate admission principal; absent = POST 501. */
  admit?(identity: VerifiedIdentity, sessionId: string): Promise<AdmitRpc>;
  /** Read and verify one result object (session-analysis/results.ts readAnalysisResult). */
  result(ref: StoredAnalysisResult): Promise<unknown>;
  /** Live harnesses of the session in the identity's workspace (relayhistory selectedSource). */
  harnesses(identity: VerifiedIdentity, sessionId: string): Promise<string[]>;
}

export interface TurnsDeps {
  /** Harnesses holding a pointer for the session id, with live/total counts (tenant-bound, read role). */
  harnesses(scope: { orgId: string; workspaceId: string; sessionId: string }): Promise<HarnessState[]>;
  /** One harness scope's canonical rows; `signal` aborts its object reads at the deadline. */
  source(identity: CanonicalIdentity, signal: AbortSignal): Promise<CanonicalRows>;
  /** Below Cloud's 4 s read timeout. Default 3000. */
  deadlineMs?: number;
  /** READ_API_TURNS_ASSUME_NO_LEGACY: this deployment has no Neon source, so no legacy coverage marker is required. */
  assumeNoLegacy?: boolean;
}

export interface TimingDeps {
  /** Pointer rows of the session, live or tombstoned (tenant-bound, read role). */
  state(identity: CanonicalIdentity): Promise<{ pointers: number; live: number }>;
  /** The session's canonical projection; `signal` aborts its object reads at the deadline. */
  source(identity: CanonicalIdentity, signal: AbortSignal): Promise<CanonicalRows>;
  /** READ_API_TIMING_ASSUME_NO_TURNS (session-timing-source.ts TimingOptions). */
  assumeNoTurns: boolean;
  /** Below Cloud's 4 s read timeout, so a slow session falls back cleanly as a 501. Default 3000. */
  deadlineMs?: number;
}

/** Lives in config.ts (no Hono import for its other users); re-exported for existing importers. */
export { parseDirectoryWorkspaces } from "./config.ts";

/** The titles `key` values: 1 to 100 valid `<source>:<sessionId>` keys, duplicates dropped. */
function titleKeys(raw: readonly string[]): BriefTitleKey[] {
  if (raw.length < 1 || raw.length > BRIEF_TITLES_MAX_KEYS) throw bad(`key must be given 1 to ${BRIEF_TITLES_MAX_KEYS} times`);
  const seen = new Set<string>();
  const keys: BriefTitleKey[] = [];
  for (const value of raw) {
    const at = value.indexOf(":");
    const source = at < 0 ? "" : value.slice(0, at);
    const sessionId = at < 0 ? "" : value.slice(at + 1);
    if (!HARNESS_NAME.test(source)) throw bad("key source is invalid");
    if (sessionId.length < 1 || sessionId.length > MAX_LIST_ID_LENGTH) throw bad("key sessionId is invalid");
    if (seen.has(value)) continue;
    seen.add(value);
    keys.push({ source, sessionId });
  }
  return keys;
}

/** relayhistory routes/recall.ts limits for the session list and activity. */
export const SESSIONS_DEFAULT_LIMIT = 50;
export const SESSIONS_MAX_LIMIT = 500;
export const MAX_SESSION_ACTIVITY_DAYS = 92;
const MAX_LIST_SOURCES = 16;
const MAX_LIST_USERS = 20;
const MAX_LIST_ID_LENGTH = 255;
const MAX_AGENT_LENGTH = 200;
/** Must equal the literal route below (stacks/aws/__tests__/session-read-api.test.ts reads route literals). */
const SUMMARY_SEARCH_PATH = "/v1/sessions/summaries/search";
/** GET /v1/sessions/:sessionId/sources: fence-checks its own sources (both key forms) after its flag. */
const SESSION_SOURCES_PATH = /^\/v1\/sessions\/[^/]+\/sources$/u;
/** share-check and share-transcript: their SQL checks every fence under every id form, after their flags. */
const SESSION_SHARE_PATH = /^\/v1\/sessions\/[^/]+\/share-(?:check|transcript)$/u;
const SHARE_CHECK_PARAMS: ReadonlySet<string> = new Set(["workspace", "source"]);
const SHARE_TRANSCRIPT_PARAMS: ReadonlySet<string> = new Set(["workspace", "source", "limit", "cursor"]);
const HARNESS_NAME = /^[a-z0-9][a-z0-9._-]{0,63}$/u;
/** Session-list parameters the directory cannot answer: event or text questions. */
/** The only parameters GET /v1/sessions/users reads; any other is not silently ignored (501). */
const SESSION_USERS_PARAMS: ReadonlySet<string> = new Set(["workspace", "lastTsAfter", "lastTsBefore"]);
/**
 * GET /v1/sessions with READ_API_LIST_READINESS_ENABLED=true and readyOnly=true: `applied` on every 200 whose rows
 * the readiness predicate filtered. The positive signal a client must check: a reader built before list readiness
 * ignores readyOnly and answers 200 unfiltered, without this header. Never sent otherwise.
 */
export const READY_ONLY_HEADER = "X-Relayhistory-Ready-Only";

const LIST_UNSUPPORTED_PARAMS = ["q", "search", "project", "noProject", "kind", "taskRef", "noTaskRef", "tag", "since", "until"];

/** relayhistory lib/recall.ts limits. */
export const EVENTS_DEFAULT_LIMIT = 200;
export const EVENTS_MAX_LIMIT = 1000;
/** Search pages above this are not served here (Cloud asks for at most 50). */
export const SEARCH_MAX_LIMIT = 100;
export const MAX_Q_CHARS = 500;
const MAX_ID_CHARS = 512;

/**
 * The terminal-page signal for a search cursor page that reached the history
 * floor. `events` holds every match from the floor up (ClickHouse is complete
 * there); the caller continues the same read at relayhistory with `until` set
 * to `until` (inclusive, one microsecond below the floor, so relayhistory's
 * microsecond timestamps neither repeat a row served here nor skip one) and no
 * cursor. Ordering is newest first, so every later relayhistory page is older
 * still and the pagination never revisits this backend. The response carries
 * `X-Sessions-Read-Continuation: history_floor`; a caller that sees the header
 * must finish the page, and must not pass it on as a short final page.
 */
export interface Continuation {
  backend: "relayhistory";
  reason: "history_floor";
  until: string;
  /**
   * Set when the page was an `origin=` search: the backend the rest is handed to does not
   * apply that filter, so its rows are every author's (docs/message-origin.md).
   */
  originFilter?: "not_applied";
}

/**
 * READ_API_SEARCH_PARTIAL_SESSIONS=skip only (ReadApiDeps.searchSkipsPartialSessions): a page of
 * a workspace search answered while partial sessions belong to the workspace. `sessions` names
 * them (at most PARTIAL_SESSIONS_CAP) and the page holds none of their rows;
 * `session_partial_unbounded` means the check found more than it lists, carries no `sessions`
 * and excludes nothing, so stale rows of a partial session may remain. Every page is checked
 * again and carries it; the response also has `X-Sessions-Read-Incomplete: <reason>`.
 */
export interface SearchIncomplete {
  /** `lagging` (READ_API_LAGGING_AS_COMPLETE): nothing was left out; `sessions` were answered from a certified older pass. */
  reason: "session_partial" | "session_partial_unbounded" | "lagging";
  sessions?: string[];
  /** READ_API_LAGGING_AS_COMPLETE, beside `session_partial`: sessions answered from a certified older pass (not left out). */
  lagging?: string[];
}

/** One microsecond below `floorMs`, as an ISO timestamp relayhistory accepts (six fractional digits). */
export function continuationUntil(floorMs: number): string {
  return new Date(floorMs - 1).toISOString().replace(/Z$/, "999Z");
}

class HttpError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly reason?: string,
    /** Log-only reason codes (e.g. CanonicalReadError.details); never sent in the response body. */
    readonly details: readonly string[] = [],
  ) {
    super(message);
  }
}
const unsupported = (reason: string, details: readonly string[] = []) =>
  new HttpError(501, "unsupported_by_backend", `not served by this backend: ${reason}`, reason, details);
const bad = (message: string) => new HttpError(400, "bad_request", message);
/**
 * READ_API_SESSION_OPEN_CANONICAL: Retry-After for an open whose source has a live pointer but no snapshot yet.
 * Longer than the 1 s transient hint, so a client's retry cap is not the only bound on load, and shorter than
 * session_partial's 60 s, since the snapshot usually lands with the next upload.
 */
export const SESSION_OPEN_SOURCE_MISSING_RETRY_S = 10;

/** POST /v1/coordination/advisories/:advisoryId/ack, exact; the self-host service reads its body. */
export const ADVISORY_ACK_PATH = /^\/v1\/coordination\/advisories\/[^/]+\/ack$/u;
/** The ack body is {"source","sessionId"}; anything larger is refused before it is parsed. */
export const ADVISORY_ACK_MAX_BODY_BYTES = 8 * 1024;
/** An ack's `incarnation` (062220): a UUID in its canonical 8-4-4-4-12 hex form, either case. */
const ADVISORY_INCARNATION = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu;

/**
 * `origin` on /v1/events: only events this label wrote (message-origin.ts), e.g.
 * `origin=human` for human-typed messages without agent-to-agent, subagent,
 * peer or task-notification traffic. Absent or empty: no filter.
 */
function eventOrigin(raw: string | undefined): MessageOrigin | undefined {
  if (raw === undefined || raw === "") return undefined;
  if (!isMessageOrigin(raw)) throw bad(`origin must be one of ${MESSAGE_ORIGINS.join(", ")}`);
  return raw;
}

/** relayhistory clampLimit: truncate, clamp to [1, max]; junk gives the default. */
export function clampLimit(raw: string | undefined, fallback: number, max: number): number {
  if (raw === undefined) return fallback;
  const n = Math.trunc(Number(raw));
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(1, n));
}

function positiveInt(raw: string | undefined): number | undefined {
  if (raw === undefined) return undefined;
  const n = Number(raw);
  return Number.isInteger(n) && n > 0 ? n : undefined;
}

function parseTime(raw: string | undefined, name: string): number | undefined {
  if (raw === undefined || raw === "") return undefined;
  const t = Date.parse(raw);
  if (Number.isNaN(t)) throw bad(`${name} must be a date`);
  return t;
}

/** Exactly one value or none; a repeated parameter is a 400 like relayhistory's. */
function single(c: Context, name: string): string | undefined {
  const all = c.req.queries(name);
  if (!all || all.length === 0) return undefined;
  if (all.length > 1) throw bad(`${name} must be given at most once`);
  return all[0];
}

/** Parameters this phase never serves: their presence routes the call back to relayhistory. */
const UNSUPPORTED_PARAMS = ["taskRef", "noTaskRef", "tag", "agent", "noProject", "projectContains", "includeMessageId", "search", "kinds"];

function rejectUnsupported(c: Context, served: readonly string[] = []): void {
  for (const p of UNSUPPORTED_PARAMS) if (!served.includes(p) && c.req.queries(p)?.length) throw unsupported(`param_${p}`);
}

function attestWorkspace(c: Context, identity: VerifiedIdentity): void {
  const all = c.req.queries("workspace");
  // relayhistory serves an org-wide read without `workspace`; this backend is
  // workspace-scoped only, so that read stays there.
  if (!all || all.length === 0) throw unsupported("org_scope");
  if (all.length > 1 || !all[0]) throw bad("workspace must be given exactly once");
  if (all[0] !== identity.workspaceId) throw new HttpError(403, "forbidden", "workspace does not match the token");
}

/** A SearchIndexError detail that may be logged: identifier tokens joined by `:` (shared/log.ts SEARCH_ERROR_DETAIL). */
const SEARCH_ERROR_DETAIL = /^[a-z0-9_.:]+$/;

export function createReadApi(deps: ReadApiDeps) {
  if (Boolean(deps.ch) === Boolean(deps.adapter)) throw new Error("read API requires exactly one search service binding");
  if (deps.bufferedSearchGate && !deps.ch) throw new Error("buffered search gate requires the ClickHouse binding");
  const app = new Hono<{
    Variables: {
      identity: VerifiedIdentity;
      correlationId: string;
      /** Date.now() when the request entered the log middleware. */
      requestStarted: number;
      /** Date.now() right after the bearer verified: where a live stream's time starts. */
      authorizedAt: number;
      /** READ_API_OWNER_BUFFERED_PHASE_LOG=1: the events route's owner-buffered phase times, added to the request line. */
      obPhases?: OwnerBufferedPhaseTimer;
    };
  }>();
  const log = deps.log ?? (() => {});

  app.use("*", async (c, next) => {
    const incoming = c.req.header("x-correlation-id");
    const correlationId = incoming && /^[A-Za-z0-9._:-]{1,128}$/.test(incoming) ? incoming : crypto.randomUUID();
    c.set("correlationId", correlationId);
    const started = Date.now();
    c.set("requestStarted", started);
    await next();
    c.header("Cache-Control", "private, no-store");
    c.header("X-Sessions-Read-Backend", "96bulls");
    c.header("X-Correlation-Id", correlationId);
    const phases = c.get("obPhases");
    const durationMs = Date.now() - started;
    log({
      route: c.req.routePath, status: c.res.status, duration_ms: durationMs, correlation_id: correlationId,
      ...(phases && !phases.emitted ? phases.fields() : {}),
    });
    // Only a verified identity is attributed (workspace scope); an unauthenticated request is not an event.
    const identity = c.get("identity") as VerifiedIdentity | undefined;
    if (identity) captureSafely(deps.analytics, {
      kind: "session_read.request_completed", traceId: correlationId, orgId: identity.orgId, workspaceId: identity.workspaceId,
      route: c.req.routePath, status: c.res.status, durationMs,
    });
  });

  app.get("/health", (c) => c.json({ ok: true }));

  /**
   * POST /v1/cli/login (self-host only). Registered BEFORE the /v1/* bearer middleware: the
   * token arrives in the body, and this handler answers without calling next(), so that
   * middleware never runs for it. Body `{ agentRelayToken, label? }`; the token must be a
   * relaycontrol `sh_at_` token and is introspected exactly as a relaycontrol read bearer is
   * (auth.ts relaycontrolLogin). Pass-through: the access token IS the presented token, so
   * nothing is minted, signed or stored, and every later read authenticates it through the
   * same introspection. accessTokenExpiresAt = min(token exp, now + 15 min) is advisory: the
   * server keeps accepting the token until relaycontrol's own exp or revocation. There is no
   * refresh route: refreshToken repeats the access token with the same expiry, and a client
   * logs in again. A workspace off the reads' canary allowlist (READ_API_DIRECTORY_WORKSPACES)
   * is refused with 501 `login_workspace_not_enabled`, after introspection. The reply's `scopes`
   * is the token's scopes filtered to SERVED_SCOPES; a token with none of them is 403 `forbidden`
   * after the canary and expiry checks (relaycontrolLogin already refuses no `rth:read` with the
   * same 403 during introspection; this is the handler's own fail-closed check). The label is
   * validated and otherwise unused. Token values and scopes are never logged.
   */
  const selfhost = deps.selfhost;
  if (selfhost?.login) {
    const exchange = selfhost.login;
    const now = selfhost.now ?? (() => Date.now());
    const loginError = (c: Context, status: 400 | 401 | 403 | 413 | 503, code: string, message: string) => {
      if (status === 503) c.header("Retry-After", "1");
      log({ route: "/v1/cli/login", reason: "cli_login_refused", code, status, correlation_id: c.get("correlationId") });
      return c.json({ error: { code, message }, correlationId: c.get("correlationId") }, status);
    };
    app.post(
      "/v1/cli/login",
      bodyLimit({ maxSize: LOGIN_MAX_BODY_BYTES, onError: (c) => loginError(c, 413, "body_too_large", "body is too large") }),
      async (c) => {
        let token: string;
        try {
          token = parseLoginBody(await c.req.text()).agentRelayToken;
        } catch (error) {
          if (error instanceof LoginBodyError) return loginError(c, 400, error.code, error.message);
          return loginError(c, 400, "invalid_body", "body must be a JSON object");
        }
        let grant;
        try {
          grant = await exchange(token);
        } catch (error) {
          const e = error instanceof AuthError ? error : new AuthError(503, "relaycontrol_unavailable", "token introspection is unavailable");
          return loginError(c, e.status, e.code, e.message);
        }
        // Fail closed: the reads' canary allowlist applies before any success (no workspace header on refusal).
        try {
          requireCanary(grant.identity, "login");
        } catch (error) {
          return fail(c, error);
        }
        const at = now();
        const expiresAtMs = Math.min(grant.expiresAtMs, at + LOGIN_MAX_TTL_MS);
        if (!(expiresAtMs > at)) return loginError(c, 401, "token_expired", "token has expired");
        // Advertise only the scopes served here, after canary and expiry: never rth:sync, unless the
        // self-host ingest edge serves it (syncServed) AND introspection granted it.
        const served: readonly string[] = selfhost.syncServed === true ? SERVED_SCOPES_WITH_SYNC : SERVED_SCOPES;
        const scopes = grant.identity.scopes.filter((s) => served.includes(s));
        if (scopes.length === 0) return loginError(c, 403, "forbidden", "missing required scope: rth:read");
        const expiresAt = new Date(expiresAtMs).toISOString();
        log({ route: "/v1/cli/login", reason: "cli_login", status: 200, workspace_id: grant.identity.workspaceId, correlation_id: c.get("correlationId") });
        c.header("X-Relayhistory-Workspace-Id", grant.identity.workspaceId);
        return c.json({
          accessToken: token,
          accessTokenExpiresAt: expiresAt,
          refreshToken: token,
          refreshTokenExpiresAt: expiresAt,
          tokenType: "Bearer",
          scopes,
        });
      },
    );
  }

  if (deps.selfIssued) registerSelfIssuedRoutes(app as never, deps.selfIssued, log);

  /**
   * Browser reads (relay-webapp): exact allowlisted origins only, GET read routes only, bearer
   * header only, so never credentials and never the token routes. A preflight is answered here,
   * before the bearer middleware; an origin off the list gets no allow headers and the browser
   * refuses the response.
   */
  const corsOrigins = deps.corsAllowedOrigins;
  if (corsOrigins && corsOrigins.size > 0) {
    const readRoute = (path: string) => !path.startsWith("/v1/cli/") && !path.startsWith("/v1/auth/");
    app.use("/v1/*", async (c, next) => {
      const origin = c.req.header("origin");
      const allowed = origin !== undefined && corsOrigins.has(origin) && readRoute(c.req.path);
      c.header("Vary", "Origin");
      if (allowed) {
        c.header("Access-Control-Allow-Origin", origin);
        c.header("Access-Control-Expose-Headers", `X-Correlation-Id, X-Relayhistory-Workspace-Id, X-Sessions-Read-Continuation${deps.searchSkipsPartialSessions === true || deps.laggingMaxAgeMs !== undefined ? ", X-Sessions-Read-Incomplete" : ""}${deps.messageOrigin === true ? ", X-Sessions-Read-Origin" : ""}${deps.listReadiness === true ? `, ${READY_ONLY_HEADER}` : ""}${deps.sessionPartialRetryable === true ? ", Retry-After" : ""}`);
      }
      if (c.req.method === "OPTIONS") {
        if (allowed) {
          // The advisory ack is the one CORS POST, and only while its routes are enabled.
          const ackPost = deps.coordinationAdvisories?.enabled === true && ADVISORY_ACK_PATH.test(c.req.path);
          c.header("Access-Control-Allow-Methods", ackPost ? "GET, POST" : "GET");
          c.header("Access-Control-Allow-Headers", ackPost ? "authorization, content-type, x-correlation-id" : "authorization, x-correlation-id");
          c.header("Access-Control-Max-Age", "600");
        }
        return c.body(null, 204);
      }
      await next();
    });
  }

  app.use("/v1/*", async (c, next) => {
    const header = c.req.header("authorization") ?? "";
    const m = /^Bearer\s+(\S+)$/i.exec(header);
    if (!m) return c.json({ error: { code: "missing_authorization", message: "Bearer token required" }, correlationId: c.get("correlationId") }, 401);
    let identity: VerifiedIdentity;
    try {
      const workspaces = c.req.queries("workspace");
      identity = await deps.verify(m[1]!, workspaces?.length === 1 && workspaces[0] ? { workspace: workspaces[0] } : {});
    } catch (error) {
      const e = error instanceof AuthError ? error : new AuthError(401, "invalid_token", "token is not valid");
      if (e.status === 503) c.header("Retry-After", "1");
      return c.json({ error: { code: e.code, message: e.message }, correlationId: c.get("correlationId") }, e.status);
    }
    if (!identity.orgId || !identity.workspaceId)
      return c.json({ error: { code: "invalid_token", message: "token carries no workspace" }, correlationId: c.get("correlationId") }, 401);
    if (!identity.scopes.includes("rth:read"))
      return c.json({ error: { code: "forbidden", message: "missing required scope: rth:read" }, correlationId: c.get("correlationId") }, 403);
    c.set("identity", identity);
    c.set("authorizedAt", Date.now());
    await next();
    c.header("X-Relayhistory-Workspace-Id", identity.workspaceId);
  });

  // partialRetryable: the route says this request is a session-scoped FIRST page, the only place
  // ReadApiDeps.sessionPartialRetryable turns the 501 session_partial into a retryable 503.
  const fail = (c: Context, error: unknown, partialRetryable = false) => {
    const correlationId = c.get("correlationId") as string;
    const identity = c.get("identity") as VerifiedIdentity | undefined;
    if (error instanceof HttpError) {
      if (partialRetryable && deps.sessionPartialRetryable === true && error.status === 501 && error.reason === "session_partial") {
        c.header("Retry-After", "60");
        log({ route: c.req.routePath, reason: "session_partial", status: 503, correlation_id: correlationId });
        return c.json({ error: { code: "backend_unavailable", message: "session is not fully readable yet; retry later", reason: "session_partial" }, correlationId }, 503);
      }
      if (error.code === "buffered_fenced") {
        c.header("Retry-After", "1");
        log({ route: c.req.routePath, reason: "buffered_fenced", status: 503, correlation_id: correlationId });
      }
      if (error.status === 501)
        log({
          route: c.req.routePath,
          reason: error.reason,
          status: 501,
          ...canonicalReasonCodeFields(error.details),
          correlation_id: correlationId,
        });
      return c.json({ error: { code: error.code, message: error.message, ...(error.reason ? { reason: error.reason } : {}) }, correlationId }, error.status as never);
    }
    if (error instanceof CursorError) {
      return error.code === "foreign_cursor"
        ? c.json({ error: { code: "unsupported_by_backend", message: error.message, reason: "foreign_cursor" }, correlationId }, 501)
        : c.json({ error: { code: "bad_request", message: error.message }, correlationId }, 400);
    }
    if (error instanceof TenantMismatchError) {
      log({ route: c.req.routePath, reason: "cross_tenant_rows", status: 500, org_id: identity?.orgId, workspace_id: identity?.workspaceId, correlation_id: correlationId });
      return c.json({ error: { code: "internal", message: "read refused" }, correlationId }, 500);
    }
    if (error instanceof ClickHouseError) {
      // 159 TIMEOUT_EXCEEDED: the same answer relayhistory gives a cancelled search.
      const timeout = error.code === "159";
      log({ route: c.req.routePath, reason: timeout ? "clickhouse_timeout" : "clickhouse_error", error_code: error.code ?? String(error.status), status: 503, correlation_id: correlationId });
      return c.json({ error: { code: timeout ? "search_timeout" : "backend_unavailable", message: timeout ? "search took too long" : "read backend unavailable" }, correlationId }, 503);
    }
    // Every SearchIndexError's detail code, so a 503 names its cause (a deadline, partial_results, a contract check,
    // a credential failure). Only identifier tokens, as log.ts searchIndexErrorDetail, never backend text.
    const detail = error instanceof SearchIndexError && typeof error.detail === "string" && SEARCH_ERROR_DETAIL.test(error.detail)
      ? error.detail.slice(0, 256)
      : undefined;
    // A read deadline's timeout names the step it guarded (page.ts DeadlineStep), so a 503 says which stalled.
    const step = error instanceof DeadlineTimeoutError ? error.step : undefined;
    log({ route: c.req.routePath, reason: "unavailable", error_code: (error as { name?: string })?.name ?? "error", ...(detail ? { error_detail: detail } : {}), ...(step ? { error_step: step } : {}), status: 503, correlation_id: correlationId });
    return c.json({ error: { code: "backend_unavailable", message: "read backend unavailable" }, correlationId }, 503);
  };

  const pageDeps = () => ({ ch: deps.ch, adapter: deps.adapter, completeSinceMs: deps.completeSinceMs, liveness: deps.liveness, timeoutMs: deps.timeoutMs, bufferedGate: deps.bufferedSearchGate,
    ...(deps.laggingMaxAgeMs !== undefined ? { laggingMaxAgeMs: deps.laggingMaxAgeMs } : {}) });

  if (deps.operatorErased) app.use("/v1/sessions/:sessionId/*", async (c, next) => {
    // The batched visibility route is a literal sub-path, not a session id. Its SQL boundary applies
    // erasure fences to every requested key after the route's own body workspace and control gates.
    if (c.req.path === SESSION_VISIBILITY_PATH) return next();
    // The workspace-wide summary search is a literal sub-path, not a session: never treat "summaries" as a
    // session id here (no fence lookup, and no attestation ahead of the route's own flag check).
    if (c.req.path === SUMMARY_SEARCH_PATH) return next();
    // /sources has no `source` key, so this gate would only attest ahead of its flag check; the route
    // applies the same fence itself, per source and under every form of the id.
    // (This gate keys the fence on the requested id only: a fence written under another alias of
    // the same session is not seen here. Left as is; the per-session routes it guards take one.)
    if (SESSION_SOURCES_PATH.test(c.req.path)) return next();
    // A fenced session must answer the share routes' own `not_found`, not this gate's 404.
    if (SESSION_SHARE_PATH.test(c.req.path)) return next();
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      const sources = c.req.queries("source") ?? [];
      const source = sources[0], sessionId = c.req.param("sessionId");
      // Let each route retain its validation errors for malformed/ambiguous keys.
      if (sources.length !== 1 || !source || !HARNESS_NAME.test(source) || !sessionId || sessionId.length > MAX_ID_CHARS) return next();
      const key = { orgId: identity.orgId, workspaceId: identity.workspaceId, source, sessionId };
      const notFound = () => fail(c, new HttpError(404, "not_found", "Session not found"));
      if (await deps.operatorErased!(key)) return notFound();
      await next();
      // An open live stream checks this fence itself before every delivery (live-stream.ts).
      if (c.res.headers.get("content-type")?.startsWith("text/event-stream")) return;
      // A fence that committed during object/model IO wins before any successful payload leaves.
      if (c.res.status >= 200 && c.res.status < 300 && await deps.operatorErased!(key)) c.res = notFound();
    } catch (error) { return fail(c, error instanceof HttpError ? error : new HttpError(503, "backend_unavailable", "read backend unavailable")); }
  });

  /** Gate telemetry: two integer counts only (checked, and the per-reason drops summed), never ids or content. */
  async function gatedPage(c: Context, input: EventQuery) {
    const page = await readEventPage(pageDeps(), input);
    if (page.buffered && page.buffered.checked > 0)
      log({ route: c.req.routePath, reason: "buffered_gate", buffered_checked: page.buffered.checked, buffered_dropped: droppedTotal(page.buffered.dropped), correlation_id: c.get("correlationId") });
    return page;
  }

  /**
   * Session reads: erased → empty page; history older than the floor → 501;
   * a partial session (`needs_full = 1`) → 501 `session_partial` when
   * pagination starts (no cursor), so the caller reads it from relayhistory.
   * READ_API_LAGGING_AS_COMPLETE: a session the state lists as lagging is served, and the gate returns the
   * `incomplete` marker its answer must carry (with X-Sessions-Read-Incomplete), as workspace search does.
   */
  async function sessionGate(
    identity: VerifiedIdentity, sessionId: string, source: string | undefined, continuing: boolean,
    /** The same sessionStart answer when the owner-buffered events branch already asked it (one call per request). */
    known?: Awaited<ReturnType<Liveness["sessionStart"]>>,
  ): Promise<"empty" | "ok" | { incomplete: SearchIncomplete }> {
    const start = known ?? (await deps.liveness.sessionStart(identity.orgId, identity.workspaceId, sessionId, source));
    if (start.pointers > 0 && start.live === 0) return "empty";
    if (deps.completeSinceMs > 0) {
      if (start.createdAtMs === null) throw unsupported("history_floor_unknown_session");
      if (start.createdAtMs < deps.completeSinceMs) throw unsupported("history_floor");
    }
    if (continuing) return "ok";
    const partials = await partialSessionsState(pageDeps(), identity.orgId, sessionId, identity.workspaceId);
    if (partials.sessions.length > 0) throw unsupported("session_partial");
    return partials.lagging.length > 0 ? { incomplete: { reason: "lagging", sessions: partials.lagging } } : "ok";
  }

  /**
   * Owner-only buffered reads (RELAYHISTORY_READ_OWNER_BUFFERED): the deps when the flag is on,
   * the token carries a user, and the token's workspace is on both READ_API_DIRECTORY_WORKSPACES
   * and the owner-buffered canary allowlist READ_API_OWNER_BUFFERED_WORKSPACES (each "*" or
   * listing it; unset/empty = none). Otherwise undefined and the caller's route runs exactly as
   * without the flag. With READ_API_OWNER_BUFFERED_INDEX_VERIFY=on the deps carry indexCheck, and
   * every gated read (owner-buffered.ts) proves ingest_buffer_outbox_user_buffered_idx first: not
   * proven is a BufferedFenced before any candidate (detail routes answer as without the flag,
   * logged buffered_unverified; the list is fenced), with error_code index_missing, index_invalid or
   * index_unverified.
   */
  function ownerBufferedFor(identity: VerifiedIdentity): OwnerBufferedDeps | undefined {
    const ob = deps.ownerBuffered;
    if (!ob || ob.enabled !== true || !identity.userId) return undefined;
    const listed = (allowed: ReadonlySet<string> | "*" | undefined) => !!allowed && (allowed === "*" || allowed.has(identity.workspaceId));
    if (!listed(deps.directoryWorkspaces) || !listed(ob.workspaces)) return undefined;
    return ob;
  }
  const bufferedScope = (identity: VerifiedIdentity): BufferedScope => ({ orgId: identity.orgId, workspaceId: identity.workspaceId, userId: identity.userId });
  const bufferedFenced = () => new HttpError(503, "buffered_fenced", "buffered read fenced; retry", "buffered_fenced");

  /**
   * The caller's buffered turn rows of one session for a detail route, through the gated path
   * (readOwnerBufferedTurns: authority observed before the RPCs and again after every S3 read,
   * before any byte). Authority unavailable before any buffered candidate was found: logged,
   * null (the route's existing 501, exactly as without the flag). Fenced once a candidate was
   * found: 503 buffered_fenced. Over the byte bounds: logged `buffered_too_large`, null. A
   * tenant mismatch is a 500; any other failure is logged and answers null.
   */
  const bufferedTurns = (c: Context, identity: VerifiedIdentity, ob: OwnerBufferedDeps, sessionId: string, source: string) =>
    bufferedDetail(c, () => readOwnerBufferedTurns(ob, bufferedScope(identity), source, sessionId));
  /** The caller's buffered event rows of one session (readOwnerBufferedEvents), with bufferedTurns' outcomes. */
  const bufferedEvents = (c: Context, identity: VerifiedIdentity, ob: OwnerBufferedDeps, sessionId: string, source: string, opts: OwnerBufferedReadOptions) =>
    bufferedDetail(c, () => readOwnerBufferedEvents(ob, bufferedScope(identity), source, sessionId, opts));

  /**
   * READ_API_OWNER_BUFFERED_PHASE_LOG=1: when the client cancels the request (request.signal
   * aborts; in workerd only with the enable_request_signal compatibility flag), log the phase
   * times once, at once, with `aborted_phase` (the phase in progress, else "none"): the request
   * line may never be written for a canceled invocation. Returns the listener's removal.
   */
  function logPhasesOnAbort(c: Context, phases: OwnerBufferedPhaseTimer): () => void {
    const signal = c.req.raw.signal;
    const onAbort = () => {
      if (phases.emitted) return;
      phases.emitted = true;
      log({
        route: c.req.routePath, reason: "request_aborted", duration_ms: Date.now() - (c.get("requestStarted") as number),
        correlation_id: c.get("correlationId"), ...phases.fields("none"),
      });
    };
    signal.addEventListener("abort", onAbort, { once: true });
    return () => signal.removeEventListener("abort", onAbort);
  }

  async function bufferedDetail<T extends object>(c: Context, read: () => Promise<T | null | UnverifiedBeforeCandidate>): Promise<T | null> {
    try {
      const served = await read();
      if (served && "unverifiedBeforeCandidate" in served) {
        log({ route: c.req.routePath, reason: "buffered_unverified", error_code: fenceSubtype(served.unverifiedBeforeCandidate), ...(served.unverifiedSqlstateClass ? { sqlstate: served.unverifiedSqlstateClass } : {}), correlation_id: c.get("correlationId") });
        return null;
      }
      return served as T | null;
    } catch (error) {
      if (error instanceof BufferedTooLarge) {
        log({ route: c.req.routePath, reason: "buffered_too_large", correlation_id: c.get("correlationId") });
        return null;
      }
      if (error instanceof BufferedFenced) {
        log({ route: c.req.routePath, reason: "buffered_fenced", error_code: fenceSubtype(error.reason), ...(error.sqlstateClass ? { sqlstate: error.sqlstateClass } : {}), correlation_id: c.get("correlationId") });
        throw bufferedFenced();
      }
      if (error instanceof TenantMismatchError || error instanceof HttpError) throw error;
      if (error instanceof BufferedProjectionFailed) {
        log({ route: c.req.routePath, reason: "buffered_projection_failed", error_code: error.reason, correlation_id: c.get("correlationId") });
        return null;
      }
      log({ route: c.req.routePath, reason: "buffered_detail_error", error_code: (error as { name?: string })?.name ?? "error", correlation_id: c.get("correlationId") });
      return null;
    }
  }

  /**
   * A cursor issued by one backend (canonical or owner-buffered) presented while the other now
   * serves this session. Refused rather than restarted, skipped or continued: a buffered position
   * continued on canonical rows would skip the partial-session check and could read a canonical
   * transcript that is not yet complete against the buffered set (docs/session-read-api-design.md).
   */
  const cursorTransition = () =>
    new HttpError(409, "cursor_backend_transition", "the cursor was issued by another backend for this session; restart pagination without a cursor", "cursor_backend_transition");

  /**
   * relayhistory's `messageId` (record.payload.message_id, null when the record has none) for one
   * page of a session's events. The search store does not hold it, so it comes from the session's
   * canonical objects, tenant-bound like every canonical read and under the same deadline. `source`
   * is required because a canonical identity names one harness. A refused read is a 501: a page of
   * missing ids would look like messages that have none.
   */
  async function withMessageIds<E extends { eventId: string; machineId: string; kind: string }>(identity: VerifiedIdentity, sessionId: string, source: string | undefined, events: E[]): Promise<Array<E & { messageId: string | null }>> {
    if (source === undefined) throw unsupported("message_id_source_required");
    if (events.length === 0) return [];
    const canonical = deps.eventMessageIds!;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let snapshot: CanonicalRows;
    try {
      snapshot = await Promise.race([
        canonical.source({ orgId: identity.orgId, workspaceId: identity.workspaceId, sessionId, source }, controller.signal),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(new CanonicalReadError("deadline"));
            controller.abort();
          }, canonical.deadlineMs ?? 3000);
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
    const key = (eventId: unknown, machineId: unknown, kind: unknown) => JSON.stringify([eventId, machineId, kind]);
    const ids = new Map<string, string>();
    const known = new Set<string>();
    for (const { table, row } of snapshot.rows) {
      if (table !== "convergence_events") continue;
      known.add(key(row.event_id, row.machine_id, row.kind));
      const payload = (row.record as { payload?: { message_id?: unknown } } | undefined)?.payload;
      if (typeof payload?.message_id === "string") ids.set(key(row.event_id, row.machine_id, row.kind), payload.message_id);
    }
    // An event the canonical objects do not hold (backfilled history) has an unknown id, not a null one.
    if (events.some((event) => !known.has(key(event.eventId, event.machineId, event.kind)))) throw unsupported("message_id_no_canonical_event");
    return events.map((event) => ({ ...event, messageId: ids.get(key(event.eventId, event.machineId, event.kind)) ?? null }));
  }

  /** True when an operator erase fence (where one is bound) holds any id form of this source; checked one at a time. */
  async function hostedFenced(identity: VerifiedIdentity, source: string, forms: Iterable<string>): Promise<boolean> {
    const erased = deps.operatorErased;
    if (!erased) return false;
    for (const id of forms)
      if (await erased({ orgId: identity.orgId, workspaceId: identity.workspaceId, source, sessionId: id })) return true;
    return false;
  }

  /**
   * The hosted canonical events read without `source`: the live sources of the session id
   * (session-sources.ts), their rows rechecked as the /sources route does (tenant, harness name,
   * and the requested id among the row's physical or source ids, which the statement guarantees).
   * Where an operator erase fence is bound, a source is dropped when any form of its key is fenced
   * (the requested id and each physical and source id its live rows hold), before the count, as
   * /sources drops it. Then: more than one left = 501 `events_canonical_source_ambiguous` (no
   * merge); one left = that source and its id forms (the route rechecks them after the object
   * read); none left but one was fenced = 404; no rows = undefined (the route as without the flag).
   * An id that is also an alias of another source's session counts as two sources.
   */
  async function hostedSource(identity: VerifiedIdentity, sessionId: string, reader: SessionSources): Promise<{ source: string; forms: string[] } | undefined> {
    const rows = await reader(identity.orgId, identity.workspaceId, sessionId);
    if (rows.length > SESSION_SOURCES_MAX) throw new Error("session sources out of contract");
    const ids = new Map<string, Set<string>>();
    for (const row of rows) {
      if (row.org_id !== identity.orgId || row.workspace_id !== identity.workspaceId) throw new TenantMismatchError();
      if (typeof row.harness !== "string" || !HARNESS_NAME.test(row.harness)) throw new Error("session sources out of contract");
      if (!Array.isArray(row.session_ids) || !Array.isArray(row.canonical_ids) ||
          (!row.session_ids.includes(sessionId) && !row.canonical_ids.includes(sessionId))) throw new Error("session sources out of contract");
      const forms = ids.get(row.harness) ?? new Set([sessionId]);
      for (const id of [...row.session_ids, ...row.canonical_ids]) if (typeof id === "string" && id !== "") forms.add(id);
      ids.set(row.harness, forms);
    }
    const kept: string[] = [];
    let fenced = false;
    for (const source of [...ids.keys()].sort()) {
      if (await hostedFenced(identity, source, ids.get(source)!)) { fenced = true; continue; }
      kept.push(source);
    }
    if (kept.length > 1) throw unsupported("events_canonical_source_ambiguous");
    const [source] = kept;
    if (source === undefined) {
      if (fenced) throw new HttpError(404, "not_found", "Session not found");
      return undefined;
    }
    return { source, forms: [...ids.get(source)!] };
  }

  app.get("/v1/sessions/:sessionId/events", async (c) => {
    let stopAbortLog: (() => void) | undefined;
    let partialRetryable = false;
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      rejectUnsupported(c, deps.eventMessageIds ? ["includeMessageId"] : []);
      for (const p of ["q", "since", "until", "kind", "session", "project", "origin"]) if (c.req.queries(p)?.length) throw unsupported(`param_${p}`);
      const includeMessageId = deps.eventMessageIds !== undefined && single(c, "includeMessageId") === "true";
      const sessionId = c.req.param("sessionId");
      if (!sessionId || sessionId.length > MAX_ID_CHARS) throw bad("sessionId is not valid");
      const source = single(c, "source") || undefined;
      const order = single(c, "order") === "desc" ? "desc" : "asc";
      const limit = clampLimit(single(c, "limit"), EVENTS_DEFAULT_LIMIT, EVENTS_MAX_LIMIT);
      const maxContent = positiveInt(single(c, "maxContent"));
      const rawCursor = single(c, "cursor");
      // Owner-buffered events (READ_API_OWNER_BUFFERED_EVENTS=on on top of owner-buffered reads and
      // both allowlists, `source` given): decided before sessionGate, on the pointer count alone.
      // Any canonical pointer: canonical serves the whole response and no buffered read runs.
      let start: Awaited<ReturnType<Liveness["sessionStart"]>> | undefined;
      const ob = source !== undefined ? ownerBufferedFor(identity) : undefined;
      if (ob?.events === true && source !== undefined && !rawCursor?.startsWith(CANONICAL_CURSOR_PREFIX)) {
        const presented = decodeBackendCursor(rawCursor);
        // READ_API_OWNER_BUFFERED_PHASE_LOG=1: per-phase times on the request line (durations only).
        const phases = ob.phaseLog === true ? new OwnerBufferedPhaseTimer() : undefined;
        if (phases) {
          c.set("obPhases", phases);
          stopAbortLog = logPhasesOnAbort(c, phases);
        }
        const sessionStart = () => deps.liveness.sessionStart(identity.orgId, identity.workspaceId, sessionId, source);
        start = await (phases ? phases.time("session_start", sessionStart) : sessionStart());
        if (start.pointers === 0) {
          const served = await bufferedEvents(c, identity, ob, sessionId, source, { signal: c.req.raw.signal, phases });
          if (served && (served.erased || served.rows.length > 0)) {
            if (served.erased) {
              c.header(BUFFERED_HEADER, "1");
              return c.json({ sessionId, events: [], nextCursor: null, correlationId: c.get("correlationId") });
            }
            if (presented?.backend === "canonical") throw cursorTransition();
            const page = readBufferedEventPage(served.rows, { order, limit, maxContent, cursor: presented?.position });
            c.header(BUFFERED_HEADER, "1");
            log({ route: c.req.routePath, reason: "buffered_events_served", events: page.events.length, correlation_id: c.get("correlationId") });
            return c.json({ sessionId, events: page.events, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
          }
        }
        // Hidden, or canonical now serves: a buffered cursor cannot continue here.
        if (presented?.backend === "buffered") throw cursorTransition();
      }
      const objectCursor = rawCursor?.startsWith(CANONICAL_CURSOR_PREFIX) === true;
      const cursor = objectCursor ? undefined : decodeCursor(rawCursor);
      partialRetryable = !objectCursor && cursor === undefined;
      // Search retention is not canonical object retention. Only the Node
      // service with a verified Locker source can answer this exact old scope;
      // workspace search and the hosted/Worker paths retain their floor.
      const directoryCovered = deps.directoryWorkspaces === "*" || deps.directoryWorkspaces?.has(identity.workspaceId) === true;
      // READ_API_SESSION_OPEN_CANONICAL: a covered open is answered from the canonical objects only, through
      // failure; a legacy index cursor (cursor !== undefined) stays on the index below.
      if (deps.sessionOpenCanonical === true && cursor === undefined && deps.selfhost && deps.canonicalEvents && directoryCovered) {
        let openSource = source;
        // The id forms the fence is rechecked under: a resolved source's forms, or the requested id for a named
        // source (the middleware's key; it rechecks only a 2xx, so a failure must be checked here).
        let openForms: string[] = [sessionId];
        if (openSource === undefined) {
          if (!deps.sessionSources) throw new HttpError(503, "backend_unavailable", "session sources are not configured", "session_sources_unconfigured");
          let resolved: Awaited<ReturnType<typeof hostedSource>>;
          try {
            resolved = await hostedSource(identity, sessionId, deps.sessionSources);
          } catch (error) {
            if (error instanceof HttpError && error.reason === "events_canonical_source_ambiguous")
              throw new HttpError(409, "session_source_ambiguous", "the session has more than one live source; name one with ?source=", "session_source_ambiguous");
            throw error;
          }
          if (!resolved) throw new HttpError(404, "not_found", "Session not found", "session_source_missing");
          openSource = resolved.source;
          openForms = resolved.forms;
        }
        const openStart = openSource === source
          ? (start ??= await deps.liveness.sessionStart(identity.orgId, identity.workspaceId, sessionId, openSource))
          : await deps.liveness.sessionStart(identity.orgId, identity.workspaceId, sessionId, openSource);
        if (!(openStart.live > 0)) throw new HttpError(404, "not_found", "Session not found", "session_source_missing");
        const fenced = () => hostedFenced(identity, openSource, openForms);
        let page;
        try {
          page = await canonicalEventPage(deps.canonicalEvents, deps.liveness,
            { orgId: identity.orgId, workspaceId: identity.workspaceId, sessionId, source: openSource, order, limit, maxContent, cursor: undefined }, objectCursor ? rawCursor : undefined,
            { followGeneration: true });
        } catch (error) {
          // A fence that committed during the failed read wins over any error, an unexpected one included: no
          // retry hint that the session is still there.
          if (await fenced()) throw new HttpError(404, "not_found", "Session not found");
          if (!(error instanceof CanonicalReadError)) throw error;
          if (error.status === 400) throw bad("canonical cursor is not valid");
          if (objectCursor && error.reason === "source_generation_changed") throw cursorTransition();
          // A tenant mismatch is a refusal, never a retry; so is anything the objects answer as unsupported.
          if (error.status !== 503 || error.reason === "tenant_mismatch") throw unsupported(`events_canonical_${error.reason}`, error.details);
          // A missing snapshot is not a transient IO fault: it lasts until an upload lands, so it gets a
          // longer hint and its own log reason (alert on it). Transient faults keep the 1 s hint.
          const missing = error.details.includes(CANONICAL_SOURCE_MISSING);
          log({ route: c.req.routePath, reason: missing ? "session_open_canonical_source_missing" : "session_open_canonical_retry",
            canonical_reason: error.reason, correlation_id: c.get("correlationId") });
          c.header("Retry-After", missing ? String(SESSION_OPEN_SOURCE_MISSING_RETRY_S) : "1");
          throw new HttpError(503, "backend_unavailable", "the session's objects could not be read; retry", `events_canonical_${error.reason}`);
        }
        const events = includeMessageId ? await withMessageIds(identity, sessionId, openSource, page.events) : page.events;
        // A fence that committed during the object read wins before any content leaves.
        if (await fenced()) throw new HttpError(404, "not_found", "Session not found");
        return c.json({ sessionId, events, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
      }
      if (source !== undefined && deps.selfhost && deps.canonicalEvents && deps.adapter?.index.backend === "postgres" &&
          (deps.directoryWorkspaces === "*" || deps.directoryWorkspaces?.has(identity.workspaceId))) {
        start ??= await deps.liveness.sessionStart(identity.orgId, identity.workspaceId, sessionId, source);
        if (start.live > 0 && start.createdAtMs !== null && (start.createdAtMs < deps.completeSinceMs || objectCursor)) {
          if (cursor) throw unsupported("canonical_cursor_required");
          const check = async () => {
            if ((await partialSessions(pageDeps(), identity.orgId, sessionId, identity.workspaceId)).length > 0)
              throw unsupported("session_partial");
          };
          // Recheck completeness on every page and after the generation-fenced
          // object read; a cursor never licenses a stale/partial projection.
          await check();
          let page;
          try {
            page = await canonicalEventPage(deps.canonicalEvents, deps.liveness,
              { orgId: identity.orgId, workspaceId: identity.workspaceId, sessionId, source, order, limit, maxContent, cursor }, objectCursor ? rawCursor : undefined);
          } catch (error) {
            if (error instanceof CanonicalReadError) throw error.status === 400 ? bad("canonical cursor is not valid") : unsupported(`events_canonical_${error.reason}`, error.details);
            throw error;
          }
          const events = includeMessageId ? await withMessageIds(identity, sessionId, source, page.events) : page.events;
          await check();
          return c.json({ sessionId, events, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
        }
      }
      // The hosted equivalent (READ_API_CANONICAL_EVENTS_HOSTED): its own allowlist, sessions older
      // than the floor only, one resolved source, and 409 on a cursor from the other backend.
      const hosted = deps.canonicalEventsHosted;
      if (hosted && !deps.selfhost && deps.canonicalEvents &&
          (hosted.workspaces === "*" || hosted.workspaces.has(identity.workspaceId))) {
        // The same sessionStart sessionGate asks below (one call per request).
        start ??= await deps.liveness.sessionStart(identity.orgId, identity.workspaceId, sessionId, source);
        const old = (s: Awaited<ReturnType<Liveness["sessionStart"]>>) => s.live > 0 && s.createdAtMs !== null && s.createdAtMs < deps.completeSinceMs;
        let served = source;
        // The id forms of a source this block resolved itself (no `source` given), for the post-read
        // fence recheck; with `source` given the fence middleware rechecks instead.
        let resolvedForms: string[] | undefined;
        let eligible = old(start);
        if (eligible && served === undefined) {
          const resolved = await hostedSource(identity, sessionId, hosted.sources);
          if (resolved === undefined) eligible = false;
          else {
            served = resolved.source;
            resolvedForms = resolved.forms;
            eligible = old(await deps.liveness.sessionStart(identity.orgId, identity.workspaceId, sessionId, served));
          }
        }
        if (eligible && served !== undefined) {
          if (cursor) throw cursorTransition();
          const check = async () => {
            if ((await partialSessions(pageDeps(), identity.orgId, sessionId, identity.workspaceId)).length > 0)
              throw unsupported("session_partial");
          };
          await check();
          let page;
          try {
            page = await canonicalEventPage(deps.canonicalEvents, deps.liveness,
              { orgId: identity.orgId, workspaceId: identity.workspaceId, sessionId, source: served, order, limit, maxContent, cursor }, objectCursor ? rawCursor : undefined);
          } catch (error) {
            if (error instanceof CanonicalReadError) {
              if (objectCursor && error.reason === "source_generation_changed") throw cursorTransition();
              throw error.status === 400 ? bad("canonical cursor is not valid") : unsupported(`events_canonical_${error.reason}`, error.details);
            }
            throw error;
          }
          const events = includeMessageId ? await withMessageIds(identity, sessionId, served, page.events) : page.events;
          await check();
          // A fence that committed during the object read wins before any content leaves.
          if (resolvedForms && await hostedFenced(identity, served, resolvedForms)) throw new HttpError(404, "not_found", "Session not found");
          return c.json({ sessionId, events, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
        }
        if (objectCursor) throw cursorTransition();
      }
      if (objectCursor) throw unsupported("canonical_cursor_scope");
      const gate = await sessionGate(identity, sessionId, source, cursor !== undefined, start);
      if (gate === "empty")
        return c.json({ sessionId, events: [], nextCursor: null, correlationId: c.get("correlationId") });
      const page = await gatedPage(
        c,
        { orgId: identity.orgId, workspaceId: identity.workspaceId, sessionId, source, order, limit, maxContent, cursor },
      );
      const events = includeMessageId ? await withMessageIds(identity, sessionId, source, page.events) : page.events;
      if (gate !== "ok") {
        skippedPartials(c, gate.incomplete);
        return c.json({ sessionId, events, nextCursor: page.nextCursor, incomplete: gate.incomplete, correlationId: c.get("correlationId") });
      }
      return c.json({ sessionId, events, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
    } catch (error) {
      if (error instanceof CanonicalReadError) return fail(c, unsupported(`message_id_canonical_${error.reason}`, error.details));
      return fail(c, error, partialRetryable);
    } finally {
      stopAbortLog?.();
    }
  });

  app.get("/v1/sessions/:sessionId/live", async (c) => {
    // The stream's time runs from the bearer's verification (auth middleware), so the erase-fence lookups and
    // everything else before the first frame come out of it.
    const authorizedAt = c.get("authorizedAt");
    let release: LiveLease | null = null;
    const closed = new AbortController();
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      rejectUnsupported(c);
      const sessionId = c.req.param("sessionId");
      if (!sessionId || sessionId.length > MAX_ID_CHARS) throw bad("sessionId is not valid");
      const source = single(c, "source");
      if (!source || !HARNESS_NAME.test(source)) throw bad("source is required");
      const maxContent = positiveInt(single(c, "maxContent"));
      const cursor = single(c, "cursor") || undefined;
      const live = deps.live;
      if (!live) throw unsupported("live_not_configured");
      requireCanary(identity, "live");
      const key = { orgId: identity.orgId, workspaceId: identity.workspaceId, source, sessionId };
      const allowed = async () =>
        !(await deps.liveness.erased(key.orgId, key.workspaceId, [{ source, sessionId }])).has(keyOf({ source, sessionId })) &&
        !(deps.operatorErased && await deps.operatorErased(key));
      release = live.slots.take(JSON.stringify([identity.orgId, identity.userId]));
      if (!release) {
        c.header("Retry-After", "5");
        return c.json({ error: { code: "live_busy", message: "too many live streams are open" }, correlationId: c.get("correlationId") }, 503);
      }
      const request = c.req.raw.signal;
      if (request.aborted) closed.abort(); else request.addEventListener("abort", () => closed.abort(), { once: true });
      const deadline = () => AbortSignal.any([closed.signal, AbortSignal.timeout(5_000)]);
      const tail = live.tail(key, maxContent), lease = release;
      // Everything the tail reads or keeps is charged to this stream's slot first.
      tail.reserve = (bytes) => lease.charge(bytes);
      // The live pointer is the authorization boundary: none is an unknown, erased or not yet indexed session.
      if (!(await tail.refresh(deadline()))) {
        c.header("Retry-After", "1");
        throw new HttpError(404, "not_found", "Session not found");
      }
      let first;
      try { first = await tail.open(deadline(), cursor); }
      catch (error) {
        if (error instanceof CanonicalReadError) throw error.status === 400 ? bad("live cursor is not valid") : unsupported(`live_${error.reason}`);
        if (error instanceof LiveBusy) {
          c.header("Retry-After", "5");
          return c.json({ error: { code: "live_busy", message: "too many live streams are open" }, correlationId: c.get("correlationId") }, 503);
        }
        if (error instanceof LiveResync && error.reason === "live_busy") {
          c.header("Retry-After", "5");
          return c.json({ error: { code: "live_busy", message: "too many live streams are open" }, correlationId: c.get("correlationId") }, 503);
        }
        if (error instanceof LiveResync) {
          // The index is too far behind for the window to meet it: the same request works once it catches up.
          if (error.reason === "index_behind") c.header("Retry-After", "2");
          throw new HttpError(409, "live_resync", "reload the session, then open a new live stream", error.reason);
        }
        throw error;
      }
      if (!(await tail.refresh(deadline())) || !(await allowed())) throw new HttpError(404, "not_found", "Session not found");
      const stats: LiveStats = { frames: 0, events: 0, lagMs: [], reason: "closed" };
      const opened = Date.now(), correlationId = c.get("correlationId"), done = release;
      release = null;
      let ended = false;
      // A reader that stopped pulling: the body and its generator end before the slot is given back.
      const stalled = setTimeout(() => { stats.reason = "stalled"; body.stop(); }, live.stalledMs ?? LIVE_STALLED_MS);
      const close = () => {
        if (ended) return;
        ended = true;
        clearTimeout(stalled); closed.abort(); done();
        const lag = [...stats.lagMs].sort((a, b) => a - b);
        log({ route: "/v1/sessions/:sessionId/live", reason: `live_${stats.reason}`, duration_ms: Date.now() - opened, frames: stats.frames, events: stats.events,
          ...(lag.length ? { live_lag_p50_ms: lag[Math.floor((lag.length - 1) / 2)], live_lag_max_ms: lag[lag.length - 1] } : {}), correlation_id: correlationId });
      };
      const body = liveBody(liveFrames({ tail, identity: key, cursor, allowed, signal: closed.signal, authorizedAt }, first, stats), close, () => closed.abort());
      return c.body(body, 200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        // Proxies must not collect frames before passing them on.
        "X-Accel-Buffering": "no",
      });
    } catch (error) {
      return fail(c, error);
    } finally {
      if (release) { closed.abort(); release(); }
    }
  });

  app.get("/v1/events", async (c) => {
    let partialRetryable = false;
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      rejectUnsupported(c);
      const mode = single(c, "mode") ?? "exact";
      if (mode !== "exact" && mode !== "relevance") throw bad("mode must be exact or relevance");
      if (mode === "relevance" && !deps.adapter?.index.capabilities().relevance) throw unsupported("param_mode");
      const sessionId = single(c, "session") || undefined;
      const qRaw = single(c, "q");
      const q = qRaw === undefined || qRaw === "" ? undefined : qRaw;
      if (q !== undefined && q.length > MAX_Q_CHARS) throw bad(`q must be at most ${MAX_Q_CHARS} characters`);
      if (mode === "relevance" && !q?.trim()) throw bad("q is required for relevance mode");
      if (sessionId === undefined && q === undefined) throw unsupported("unfiltered_events");
      if (sessionId !== undefined && sessionId.length > MAX_ID_CHARS) throw bad("session is not valid");
      const source = single(c, "source") || undefined;
      const project = single(c, "project") || undefined;
      const kind = single(c, "kind") || undefined;
      const origin = eventOrigin(single(c, "origin"));
      // Off by default (MESSAGE_ORIGIN_LABELS_ENABLED), and a backend that cannot filter by
      // who wrote an event must not answer a human-only search with agent traffic.
      if (origin !== undefined && (deps.messageOrigin !== true || deps.adapter && !deps.adapter.index.capabilities().filters.includes("actor"))) throw unsupported("param_origin");
      // Every answered page says the filter was applied; a page without it is unfiltered.
      if (origin !== undefined) c.header("X-Sessions-Read-Origin", origin);
      const order: "asc" | "desc" = single(c, "order") === "asc" ? "asc" : "desc";
      const sinceMs = parseTime(single(c, "since"), "since");
      const untilMs = parseTime(single(c, "until"), "until");
      const maxContent = positiveInt(single(c, "maxContent"));
      const rawCursor = single(c, "cursor");
      const rankedFingerprint = mode === "relevance" ? relevanceFingerprint([
        deps.adapter!.index.backend, deps.adapter!.index.id, identity.orgId, identity.workspaceId,
        q, sessionId, source, project, kind, origin, sinceMs, untilMs, order, deps.completeSinceMs,
      ]) : undefined;
      const cursor = rankedFingerprint ? decodeRelevanceCursor(rawCursor, rankedFingerprint) : decodeCursor(rawCursor);
      partialRetryable = sessionId !== undefined && cursor === undefined;
      const base: EventQuery = { orgId: identity.orgId, workspaceId: identity.workspaceId, sessionId, source, kind, projectId: project, ...(origin === undefined ? {} : { actorName: origin }), q, sinceMs, untilMs, order, limit: 0, maxContent, cursor, ...(rankedFingerprint ? { mode, relevanceFingerprint: rankedFingerprint } : {}) };

      if (sessionId !== undefined) {
        base.limit = clampLimit(single(c, "limit"), EVENTS_DEFAULT_LIMIT, EVENTS_MAX_LIMIT);
        const gate = await sessionGate(identity, sessionId, source, cursor !== undefined && mode === "exact");
        if (gate === "empty")
          return c.json({ events: [], nextCursor: null, correlationId: c.get("correlationId") });
        const page = await gatedPage(c, base);
        if (gate !== "ok") {
          skippedPartials(c, gate.incomplete);
          return c.json({ events: page.events, nextCursor: page.nextCursor, incomplete: gate.incomplete, correlationId: c.get("correlationId") });
        }
        return c.json({ events: page.events, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
      }

      // Workspace search: newest first only.
      if (order === "asc") throw unsupported("search_ascending");
      const requested = clampLimit(single(c, "limit"), EVENTS_DEFAULT_LIMIT, EVENTS_MAX_LIMIT);
      if (requested > SEARCH_MAX_LIMIT) throw unsupported("search_limit");
      base.limit = requested;
      // History floor: search only where ClickHouse is complete; a page that
      // reaches the floor without filling would be missing older rows.
      const belowFloor = deps.completeSinceMs > 0 && (sinceMs === undefined || sinceMs < deps.completeSinceMs);
      if (belowFloor && mode === "relevance") throw unsupported("history_floor");
      if (belowFloor) base.sinceMs = deps.completeSinceMs;
      if (untilMs !== undefined && base.sinceMs !== undefined && untilMs < base.sinceMs) throw unsupported("history_floor");
      // A partial session of this workspace may hold matches this backend
      // lacks, so the search starts at relayhistory. Partial sessions of other
      // workspaces of the org cannot hold this workspace's rows and do not count
      // (page.ts partialSessionsInWorkspace says how one is attributed).
      // Refuse mode needs only a yes/no answer and stops at the first attributed
      // session. If its bounded scan cannot decide, it returns unbounded so the
      // caller still falls back. With searchSkipsPartialSessions the search
      // answers anyway and says so:
      // an install with no relayhistory has nowhere to fall back to, and one
      // partial session would otherwise turn search off for the workspace. The
      // check runs on EVERY page and the listed sessions' rows
      // are excluded, so a session indexed while small that later grew past the
      // bound never serves its stale rows on any page. Recomputed, not carried in
      // the cursor: the list can be PARTIAL_SESSIONS_CAP ids long, and a cursor
      // copy would go stale. Above the cap nothing is listed, so nothing can be
      // excluded: that answer is session_partial_unbounded and may hold stale rows.
      let incomplete: SearchIncomplete | undefined;
      if (deps.searchSkipsPartialSessions === true) {
        const partials = await partialSessionsInWorkspace(pageDeps(), identity.orgId, identity.workspaceId, "skip");
        if (partials.overflow) {
          if (mode === "relevance") throw unsupported("session_partial_unbounded");
          incomplete = { reason: "session_partial_unbounded" };
        }
        else if (partials.sessions.length > 0) {
          incomplete = { reason: "session_partial", sessions: partials.sessions, ...(partials.lagging ? { lagging: partials.lagging } : {}) };
          base.excludeSessionIds = partials.sessions;
        }
        else if (partials.lagging) incomplete = { reason: "lagging", sessions: partials.lagging };
      } else if (cursor === undefined || mode === "relevance") {
        const partials = await partialSessionsInWorkspace(pageDeps(), identity.orgId, identity.workspaceId, "refuse");
        if (partials.overflow) throw unsupported("session_partial_unbounded");
        if (partials.sessions.length > 0) throw unsupported("session_partial");
        if (partials.lagging) incomplete = { reason: "lagging", sessions: partials.lagging };
      }
      const page = await gatedPage(c, base);
      if (belowFloor && page.nextCursor === null) {
        // First page: nothing was issued yet, so the whole read falls back.
        if (cursor === undefined) throw unsupported("history_floor");
        // Cursor page: end this backend's part cleanly and hand the rest over.
        const continuation: Continuation = { backend: "relayhistory", reason: "history_floor", until: continuationUntil(deps.completeSinceMs), ...(origin !== undefined ? { originFilter: "not_applied" as const } : {}) };
        log({ route: c.req.routePath, reason: "history_floor_continuation", status: 200, correlation_id: c.get("correlationId") });
        // Flags the page so the caller finishes it without parsing every page body.
        c.header("X-Sessions-Read-Continuation", "history_floor");
        if (incomplete) {
          skippedPartials(c, incomplete);
          return c.json({ events: page.events, nextCursor: null, continuation, incomplete, correlationId: c.get("correlationId") });
        }
        return c.json({ events: page.events, nextCursor: null, continuation, correlationId: c.get("correlationId") });
      }
      if (incomplete) {
        skippedPartials(c, incomplete);
        return c.json({ events: page.events, nextCursor: page.nextCursor, incomplete, correlationId: c.get("correlationId") });
      }
      return c.json({ events: page.events, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
    } catch (error) {
      // The origin header only marks an answered, filtered page.
      c.header("X-Sessions-Read-Origin", undefined);
      return fail(c, error, partialRetryable);
    }
  });

  /**
   * A skipped search page's log line and header. Only on an answered page: an error after the
   * check (history floor, backend) carries neither. Counts only, never the session ids.
   */
  function skippedPartials(c: Context, incomplete: SearchIncomplete): void {
    if (incomplete.reason === "lagging")
      log({ route: c.req.routePath, reason: "lagging_served", status: 200, lagging_sessions: incomplete.sessions?.length ?? 0, excluded_sessions: 0, correlation_id: c.get("correlationId") });
    else
      log({ route: c.req.routePath, reason: `${incomplete.reason}_skipped`, status: 200, ...(incomplete.sessions ? { partial_sessions: incomplete.sessions.length } : {}), excluded_sessions: incomplete.sessions?.length ?? 0,
        ...(incomplete.lagging ? { lagging_sessions: incomplete.lagging.length } : {}), correlation_id: c.get("correlationId") });
    c.header("X-Sessions-Read-Incomplete", incomplete.reason);
  }

  /** The P3 canary allowlist (READ_API_DIRECTORY_WORKSPACES), shared by the directory and timing routes. */
  function requireCanary(identity: VerifiedIdentity, route: "directory" | "timing" | "turns" | "analysis" | "output" | "digest" | "coordination" | "catalog" | "login" | "summary" | "relayfacts" | "live"): void {
    const allowed = deps.directoryWorkspaces;
    if (!allowed || (allowed !== "*" && !allowed.has(identity.workspaceId))) throw unsupported(`${route}_workspace_not_enabled`);
  }

  /** The canary allowlist, then the directory itself. */
  function directoryFor(identity: VerifiedIdentity): Directory {
    requireCanary(identity, "directory");
    if (!deps.directory) throw unsupported("directory_not_configured");
    return deps.directory;
  }

  const directoryFail = (c: Context, error: unknown) => {
    if (error instanceof DirectoryError) {
      if (error.reason === "agent_filter_not_ready") return fail(c, unsupported("agent_filter_not_ready"));
      if (error.reason === "tenant_mismatch") return fail(c, new TenantMismatchError());
      // A row outside the cloud-client contract (e.g. a title over 90 characters): a first
      // page falls back whole, as relayhistory's directory backend does; a cursor page
      // cannot restart elsewhere, so it is a 503.
      if (error.reason === "parse" && !single(c, "cursor")) return fail(c, unsupported("directory_row_out_of_contract"));
      const correlationId = c.get("correlationId") as string;
      log({ route: c.req.routePath, reason: `directory_${error.reason}`, status: 503, correlation_id: correlationId });
      return c.json({ error: { code: "backend_unavailable", message: "read backend unavailable" }, correlationId }, 503);
    }
    return fail(c, error);
  };

  /** Repeated values, deduplicated and empty values dropped (relayhistory readSessionListFilters). */
  const repeated = (c: Context, name: string) => [...new Set((c.req.queries(name) ?? []).filter(Boolean))];

  /**
   * The list page as canonical rows UNION the caller's buffered sessions (owner-buffered.ts),
   * newest first, canonical first on equal timestamps; a buffered session whose id has a
   * live canonical pointer (any harness) or is on the canonical page is never shown
   * ("canonical wins"; pointers decide nothing else). The cursor carries both positions.
   * Buffered rows come only through readOwnerBufferedList (authority observed before the RPC
   * and again after the RPC and the live-pointer await, immediately before emit); a row whose admission fails the final head advances the buffered position but is
   * never shown. Fenced (including the READ_API_OWNER_BUFFERED_INDEX_VERIFY index check, error_code
   * index_*): the canonical page alone with X-Relayhistory-Buffered: fenced. Any
   * other buffered failure: the canonical page alone, logged `buffered_list_error`. A row of
   * another user is a 500.
   */
  async function bufferedListPage(
    c: Context, identity: VerifiedIdentity, ob: OwnerBufferedDeps,
    canonicalRows: Array<DirectoryListRow & { cursor_ts?: string }>,
    q: { limit: number; sources: string[]; notSources: string[]; bounds: Record<"lastTsAfter" | "lastTsBefore" | "firstTsAfter" | "firstTsBefore", Date | undefined>; metadata: DirectoryListMetadata },
  ) {
    directoryPage(canonicalRows, identity, q.limit); // tenant and shape checks, as the canonical-only page
    const canonical = canonicalRows.map((r) => {
      if (typeof r.cursor_ts !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$/u.test(r.cursor_ts)) throw new DirectoryError("parse");
      return r as DirectoryListRow & { cursor_ts: string };
    });
    const incoming = decodeCompositeListCursor(single(c, "cursor"));
    const inCursor = incoming === undefined || typeof incoming === "string" ? {} : incoming;
    const bLimit = Math.min(q.limit + 1, BUFFERED_LIST_MAX_LIMIT);
    let buffered: BufferedSessionRow[] = [];
    let consulted = false;
    let fenced = false;
    const shown = new Set<string>();
    // No buffered position yet: start at the canonical position, ties included.
    const cursor: BufferedListCursor | undefined = inCursor.buffered ??
      (inCursor.canonical ? { ts: cursorTsKey(inCursor.canonical.lastActivityAt), sessionId: "", source: "" } : undefined);
    try {
      // The live-pointer await runs inside the gated read, before its final authority check;
      // from here to the response nothing awaits.
      const rows = await readOwnerBufferedList(ob, bufferedScope(identity), { cursor, limit: bLimit }, (ids) =>
        deps.liveness.livePointerSessions(identity.orgId, identity.workspaceId, ids));
      const onPage = new Set(canonical.map((r) => `${r.harness}\u0000${r.session_id}`));
      for (const r of rows) if (r.visible && !r.live && !onPage.has(`${r.source}\u0000${r.session_id}`)) shown.add(`${r.source}\u0000${r.session_id}`);
      buffered = rows;
      consulted = true;
    } catch (error) {
      if (error instanceof TenantMismatchError) throw error;
      if (error instanceof BufferedFenced) {
        fenced = true;
        log({ route: c.req.routePath, reason: "buffered_fenced", error_code: fenceSubtype(error.reason), ...(error.sqlstateClass ? { sqlstate: error.sqlstateClass } : {}), correlation_id: c.get("correlationId") });
      } else log({ route: c.req.routePath, reason: "buffered_list_error", error_code: (error as { name?: string })?.name ?? "error", correlation_id: c.get("correlationId") });
    }
    const { sources, notSources, bounds } = q;
    const eligible = (r: BufferedSessionRow) => {
      if (!shown.has(`${r.source}\u0000${r.session_id}`)) return false;
      if (sources.length && !sources.includes(r.source)) return false;
      if (notSources.includes(r.source)) return false;
      const first = Date.parse(r.first_ts);
      const last = Date.parse(r.last_ts);
      if (bounds.lastTsAfter && last < bounds.lastTsAfter.getTime()) return false;
      if (bounds.lastTsBefore && last >= bounds.lastTsBefore.getTime()) return false;
      if (bounds.firstTsAfter && first < bounds.firstTsAfter.getTime()) return false;
      if (bounds.firstTsBefore && first >= bounds.firstTsBefore.getTime()) return false;
      return true;
    };
    const merged = mergeListPage({ canonical, buffered, bufferedFull: consulted && buffered.length >= bLimit, eligible, limit: q.limit });
    const canonicalPos: DirectoryCursor | undefined = merged.lastCanonical ?? inCursor.canonical;
    const bufferedPos: BufferedListCursor | undefined = merged.lastBuffered ?? inCursor.buffered;
    const nextCursor = merged.hasMore && (canonicalPos || bufferedPos) ? encodeCompositeListCursor(canonicalPos, bufferedPos) : null;
    const bufferedItems = merged.items.flatMap((i) => (i.kind === "buffered" ? [i.row] : []));
    if (fenced) c.header(BUFFERED_HEADER, "fenced");
    if (bufferedItems.length) c.header(BUFFERED_IDS_HEADER, bufferedIdsHeader(bufferedItems));
    return {
      // includeReadiness: a buffered row has no directory row, so it is never search-projection ready.
      sessions: merged.items.map((i) => (i.kind === "canonical"
        ? sessionFromDirectoryRow(i.row, q.metadata)
        : { ...bufferedSessionSummary(i.row, identity.userId), ...(q.metadata.includeReadiness ? { eventsReady: false, eventsProjectedAt: null } : {}) })),
      nextCursor,
    };
  }

  /**
   * READ_API_SESSION_QUERY=true only: the route's `q` as directory terms, or undefined without
   * one (an empty `q=` is no q, as the activity route has always read it). `search` is accepted
   * only as `search=metadata` alongside q (the directory has no other search mode); any other
   * value with q is 501 `param_search`. Without q, the list keeps its 501 `param_search` and
   * the activity route keeps ignoring `search`, as today. Malformed q = 400; a term this backend
   * cannot answer (path:, upload:, is:on-relay/off-relay, an excluded date) = 501 naming it.
   */
  function sessionQueryTerms(c: Context, route: "list" | "activity"): SessionQueryTerms | undefined {
    const raw = single(c, "q");
    const q = raw === "" ? undefined : raw;
    const search = route === "list" || q !== undefined ? single(c, "search") : undefined;
    if (search !== undefined && (search !== "metadata" || q === undefined)) throw unsupported("param_search");
    if (q === undefined) return undefined;
    if (q.length > MAX_Q_CHARS) throw bad(`q must be ${MAX_Q_CHARS} characters or fewer`);
    const parsed = parseSessionQuery(q);
    if (parsed.kind === "bad") throw bad(parsed.reason);
    if (parsed.kind === "unsupported") throw unsupported(parsed.reason);
    return parsed.terms;
  }

  /** The q terms' date window intersected into the lastTs* bounds; an empty intersection is a 400. */
  function intersectQueryDates(terms: SessionQueryTerms, bounds: { lastTsAfter?: Date; lastTsBefore?: Date }) {
    if (terms.lastTsAfter && (!bounds.lastTsAfter || terms.lastTsAfter > bounds.lastTsAfter)) bounds.lastTsAfter = terms.lastTsAfter;
    if (terms.lastTsBefore && (!bounds.lastTsBefore || terms.lastTsBefore < bounds.lastTsBefore)) bounds.lastTsBefore = terms.lastTsBefore;
    if ((terms.lastTsAfter || terms.lastTsBefore) && bounds.lastTsAfter && bounds.lastTsBefore && bounds.lastTsAfter >= bounds.lastTsBefore)
      throw bad("the q date terms do not overlap the requested time window");
  }

  /**
   * includeReadiness / readyOnly on GET /v1/sessions. With deps.listReadiness not true the param, with
   * any value, is 501 `param_<name>`, as an unsupported list param. With it on: absent = false, exactly
   * "true" = true, repeated or any other value ("false", "1", "", "TRUE") = 400, as includeShortSummary
   * answers 400 for anything but "recorded": an opt-in has one spelling, so a typo never reads as "off".
   */
  function readinessParam(c: Context, name: "includeReadiness" | "readyOnly"): boolean {
    if (!c.req.queries(name)?.length) return false;
    if (deps.listReadiness !== true) throw unsupported(`param_${name}`);
    if (single(c, name) !== "true") throw bad(`${name} must be true`);
    return true;
  }

  app.get("/v1/sessions", async (c) => {
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      // A workspace off the canary allowlist always falls back, whatever it asked.
      const directory = directoryFor(identity);
      const includeAgentName = single(c, "includeAgentName");
      if (includeAgentName !== undefined && includeAgentName !== "recorded") throw bad("includeAgentName must be recorded");
      if (includeAgentName !== undefined && !deps.selfhost) throw unsupported("param_includeAgentName");
      const includeShortSummary = single(c, "includeShortSummary");
      if (includeShortSummary !== undefined && includeShortSummary !== "recorded") throw bad("includeShortSummary must be recorded");
      if (includeShortSummary !== undefined && deps.listShortSummary !== true) throw unsupported("param_includeShortSummary");
      const includeReadiness = readinessParam(c, "includeReadiness");
      const readyOnly = readinessParam(c, "readyOnly");
      const metadata: DirectoryListMetadata = {
        ...(includeAgentName === "recorded" ? { includeAgentName } : {}),
        ...(includeShortSummary === "recorded" ? { includeShortSummary } : {}),
        ...(includeReadiness ? { includeReadiness: true as const } : {}),
      };
      const queryOn = deps.sessionQuery === true;
      for (const p of LIST_UNSUPPORTED_PARAMS) if (!(queryOn && (p === "q" || p === "search")) && c.req.queries(p)?.length) throw unsupported(`param_${p}`);
      const terms = queryOn ? sessionQueryTerms(c, "list") : undefined;
      const limit = clampLimit(single(c, "limit"), SESSIONS_DEFAULT_LIMIT, SESSIONS_MAX_LIMIT);
      const args: DirectoryListArgs = { limit };
      const sources = repeated(c, "source");
      const notSources = repeated(c, "notSource");
      for (const [name, values] of [["source", sources], ["notSource", notSources]] as const) {
        if (values.length > MAX_LIST_SOURCES) throw bad(`${name} accepts at most ${MAX_LIST_SOURCES} values`);
        if (values.some((v) => v.length > MAX_LIST_ID_LENGTH)) throw bad(`${name} must be ${MAX_LIST_ID_LENGTH} characters or fewer`);
      }
      const users = repeated(c, "user");
      if (users.length > MAX_LIST_USERS) throw bad(`user accepts at most ${MAX_LIST_USERS} values`);
      if (users.some((u) => u.length > MAX_LIST_ID_LENGTH)) throw bad(`user must be ${MAX_LIST_ID_LENGTH} characters or fewer`);
      const agent = single(c, "agent")?.trim();
      if (agent && agent.length > MAX_AGENT_LENGTH) throw bad(`agent must be ${MAX_AGENT_LENGTH} characters or fewer`);
      const projectContains = single(c, "projectContains") || undefined;
      if (projectContains && projectContains.trim().length > 200) throw bad("projectContains must be 200 characters or fewer");
      const bounds: Record<"lastTsAfter" | "lastTsBefore" | "firstTsAfter" | "firstTsBefore", Date | undefined> = {
        lastTsAfter: undefined, lastTsBefore: undefined, firstTsAfter: undefined, firstTsBefore: undefined,
      };
      for (const field of Object.keys(bounds) as Array<keyof typeof bounds>) {
        const t = parseTime(single(c, field), field);
        if (t !== undefined) bounds[field] = new Date(t);
      }
      if (terms) intersectQueryDates(terms, bounds);
      if ((bounds.lastTsAfter && bounds.lastTsBefore && bounds.lastTsAfter > bounds.lastTsBefore) ||
          (bounds.firstTsAfter && bounds.firstTsBefore && bounds.firstTsAfter > bounds.firstTsBefore))
        throw bad("an *After bound must not be later than its *Before bound");
      // What the directory cannot answer exactly stays with the current backend.
      if (limit > DIRECTORY_LIST_MAX_LIMIT) throw unsupported("limit");
      if ([...sources, ...notSources].some((v) => !HARNESS_NAME.test(v))) throw unsupported("source_format");
      if (projectContains !== undefined && projectContains.trim() === "") throw unsupported("project_contains");
      // Buffered rows: only the caller's own; agent/projectContains are not derivable without S3.
      const ob = ownerBufferedFor(identity);
      // Buffered rows have no search document: a q read never drops them silently.
      if (terms && ob !== undefined) throw unsupported("q_with_buffered");
      // readyOnly: buffered rows have no directory row, so they are never ready; the page is canonical only.
      const withBuffered = ob !== undefined && !readyOnly && !agent && !projectContains && (users.length === 0 || users.includes(identity.userId));
      if (sources.length) args.sources = sources;
      if (notSources.length) args.notSources = notSources;
      if (users.length) args.userIds = users;
      if (agent) args.agent = agent;
      if (projectContains) args.projectContains = projectContains;
      for (const [k, v] of Object.entries(bounds)) if (v) args[k as keyof typeof bounds] = v;
      if (includeReadiness || readyOnly) args.readiness = { readyOnly };
      if (terms) {
        // A q page continues only from a `b96q1:` cursor of the same query, filters and readyOnly.
        const fingerprint = queryFingerprint(terms, args, readyOnly);
        const qCursor = decodeQueryCursor(single(c, "cursor"));
        if (qCursor === "foreign" && single(c, "cursor")?.startsWith(LIST_CURSOR_PREFIX)) throw new CursorError("invalid_cursor");
        if (qCursor === "foreign") throw new CursorError("foreign_cursor");
        if (qCursor === "invalid" || (qCursor && qCursor.fingerprint !== fingerprint)) throw new CursorError("invalid_cursor");
        if (qCursor) args.cursor = { lastActivityAt: qCursor.lastActivityAt, sessionId: qCursor.sessionId, harness: qCursor.harness };
        const rows = await directory.query(identity.orgId, identity.workspaceId, { ...args, terms });
        if (rows === null) throw unsupported("directory_not_migrated");
        const page = directoryPage(rows, identity, limit, fingerprint, metadata);
        if (readyOnly) c.header(READY_ONLY_HEADER, "applied");
        return c.json({ sessions: page.sessions, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
      }
      // With q on, a `b96q1:` cursor belongs to a q read only.
      if (queryOn && single(c, "cursor")?.startsWith(QUERY_CURSOR_PREFIX)) throw new CursorError("invalid_cursor");
      // The composite cursor exists only on the buffered path; a readyOnly page's cursor carries its
      // marker (decodeReadyListCursor); otherwise main's decoder, exactly.
      const composite = withBuffered ? decodeCompositeListCursor(single(c, "cursor")) : undefined;
      const cursor = withBuffered
        ? (typeof composite === "object" ? composite.canonical : composite)
        : readyOnly ? decodeReadyListCursor(single(c, "cursor")) : decodeListCursor(single(c, "cursor"));
      if (cursor === "foreign") throw new CursorError("foreign_cursor");
      if (cursor === "invalid") throw new CursorError("invalid_cursor");
      if (cursor) args.cursor = cursor;
      const rows = await directory.list(identity.orgId, identity.workspaceId, args);
      if (rows === null) throw unsupported("directory_not_migrated");
      if (withBuffered) {
        const union = await bufferedListPage(c, identity, ob, rows, { limit, sources, notSources, bounds, metadata });
        return c.json({ sessions: union.sessions, nextCursor: union.nextCursor, correlationId: c.get("correlationId") });
      }
      const page = directoryPage(rows, identity, limit, undefined, metadata, readyOnly);
      if (readyOnly) c.header(READY_ONLY_HEADER, "applied");
      return c.json({ sessions: page.sessions, nextCursor: page.nextCursor, correlationId: c.get("correlationId") });
    } catch (error) {
      return directoryFail(c, error);
    }
  });

  /** since/until of the activity routes: both required, ordered, at most MAX_SESSION_ACTIVITY_DAYS UTC days. */
  function activityWindow(c: Context): { since: Date; until: Date } {
    const rawSince = single(c, "since");
    const rawUntil = single(c, "until");
    if (!rawSince || !rawUntil) throw bad("since and until are required");
    const sinceMs = parseTime(rawSince, "since")!;
    const untilMs = parseTime(rawUntil, "until")!;
    if (untilMs < sinceMs) throw bad("until must not be earlier than since");
    const since = new Date(sinceMs);
    const until = new Date(untilMs);
    const days = Math.round((Date.UTC(until.getUTCFullYear(), until.getUTCMonth(), until.getUTCDate()) - Date.UTC(since.getUTCFullYear(), since.getUTCMonth(), since.getUTCDate())) / 86_400_000) + 1;
    if (days > MAX_SESSION_ACTIVITY_DAYS) throw bad(`since and until may span at most ${MAX_SESSION_ACTIVITY_DAYS} UTC days`);
    return { since, until };
  }

  app.get("/v1/sessions/activity", async (c) => {
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      const directory = directoryFor(identity);
      const { since, until } = activityWindow(c);
      if (deps.sessionQuery === true) {
        const terms = sessionQueryTerms(c, "activity");
        if (terms) {
          const bounds: { lastTsAfter?: Date; lastTsBefore?: Date } = {};
          intersectQueryDates(terms, bounds);
          const rows = await directory.queryActivity(identity.orgId, identity.workspaceId, since, until, { terms, ...bounds });
          if (rows === null) throw unsupported("directory_not_migrated");
          return c.json({ since: since.toISOString(), until: until.toISOString(), days: activityDays(rows, since, until), correlationId: c.get("correlationId") });
        }
      } else {
        const q = single(c, "q");
        if (q && q.length > MAX_Q_CHARS) throw bad(`q must be ${MAX_Q_CHARS} characters or fewer`);
        if (q) throw unsupported("param_q");
      }
      const rows = await directory.activity(identity.orgId, identity.workspaceId, since, until);
      if (rows === null) throw unsupported("directory_not_migrated");
      return c.json({ since: since.toISOString(), until: until.toISOString(), days: activityDays(rows, since, until), correlationId: c.get("correlationId") });
    } catch (error) {
      return directoryFail(c, error);
    }
  });

  /**
   * GET /v1/sessions/summaries/activity: ready native session summaries per UTC day, from the
   * same source GET /v1/sessions/:id/summary reads (sessions.session_briefs through
   * session_summary_activity_for, 056000). Same workspace attestation, canary and since/until
   * rules as /v1/sessions/activity. Counts only. 501 where the summary read is not
   * configured (deps.briefSummary: the self-host service, or the hosted Lambda with
   * READ_API_BRIEF_SUMMARY_ENABLED=true) or 056000 is not applied.
   */
  app.get("/v1/sessions/summaries/activity", async (c) => {
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      requireCanary(identity, "summary");
      for (const name of Object.keys(c.req.query())) if (!["workspace", "since", "until"].includes(name)) throw unsupported(`param_${name}`);
      const { since, until } = activityWindow(c);
      if (!deps.briefSummary?.activity) throw unsupported("summary_not_configured");
      const rows = await deps.briefSummary.activity(identity.orgId, identity.workspaceId, since, until);
      if (rows === null) throw unsupported("summary_activity_not_migrated");
      return c.json({ since: since.toISOString(), until: until.toISOString(), days: summaryActivityDays(rows, activityDates(since, until)) });
    } catch (error) {
      if (error instanceof BriefSummaryError) {
        if (error.reason === "invalid_argument") return fail(c, bad("invalid since/until"));
        return c.json({ error: { code: "backend_unavailable", message: "read backend unavailable" }, correlationId: c.get("correlationId") }, 503);
      }
      return fail(c, error);
    }
  });

  /**
   * GET /v1/sessions/summaries/search?workspace=&q=&limit=: READ_API_SUMMARY_SEARCH_ENABLED=true only
   * (deps.summarySearch). Sessions whose title or scrubbed short summary contains `q` (case-folded
   * substring, at least SUMMARY_SEARCH_MIN_CHARS), newest activity first, at most `limit` (1..50,
   * default 20). ClickHouse `session_brief_documents` finds candidates; each is hydrated from the
   * directory (the authority, tombstoned rows excluded) and re-checked there, so text the directory
   * no longer holds is never served. Best-effort, not complete: currentness of the scope's
   * documents is not checked (docs/ch-brief-search-design.md), so a session whose document is not
   * published yet is missing from a normal 200. Same workspace attestation and canary as the
   * directory routes (after the flag check). No cursor: `truncated` says more candidates existed. Answers
   * `{ sessions: [<the /v1/sessions shape with shortSummary, shortSummaryGeneratedAt>], truncated }`.
   * With summarySearchBackend "postgres" the candidates come from the directory query instead
   * (postgres/summary-search.ts: one normalised phrase term, 3 meaningful characters to 200 code
   * points or 400, at most SUMMARY_SEARCH_PG_MAX_PAGES directory pages, the same re-check and
   * order); no ClickHouse binding is needed and no automatic fallback exists between the two.
   * 501 `summary_search_not_configured` (flag off, or no ClickHouse binding on the ClickHouse backend),
   * `summary_search_schema_missing` (the owner-applied DDL is absent), `q_with_buffered` (an
   * owner-buffered workspace: buffered sessions have no search document).
   */
  app.get("/v1/sessions/summaries/search", async (c) => {
    try {
      const identity = c.get("identity");
      // Flag first: flag off answers exactly the not-configured 501, whatever the query says.
      if (deps.summarySearch !== true || (deps.summarySearchBackend !== "postgres" && !deps.ch)) throw unsupported("summary_search_not_configured");
      attestWorkspace(c, identity);
      const directory = directoryFor(identity);
      for (const name of Object.keys(c.req.query())) if (!["workspace", "q", "limit"].includes(name)) throw unsupported(`param_${name}`);
      const q = (single(c, "q") ?? "").trim();
      const chars = [...q].length;
      if (chars < SUMMARY_SEARCH_MIN_CHARS) throw bad(`q must be at least ${SUMMARY_SEARCH_MIN_CHARS} characters`);
      if (chars > MAX_Q_CHARS) throw bad(`q must be ${MAX_Q_CHARS} characters or fewer`);
      // Buffered rows have no search document: a q read never drops them silently (as GET /v1/sessions?q=).
      if (ownerBufferedFor(identity) !== undefined) throw unsupported("q_with_buffered");
      const limit = clampLimit(single(c, "limit"), SUMMARY_SEARCH_DEFAULT_LIMIT, SUMMARY_SEARCH_MAX_LIMIT);
      if (deps.summarySearchBackend === "postgres") {
        const phrase = normalizeSummarySearchQ(q);
        if (!phrase.ok) throw bad(phrase.message);
        const found = await searchSummariesPostgres(directory, identity, phrase.text, limit);
        if (found === null) throw unsupported("directory_not_migrated");
        const sessions = found.rows.map((row) => sessionFromDirectoryRow(row, { includeShortSummary: "recorded" }));
        // Counts only: never the query, a session id or summary text. listed = directory rows scanned.
        log({ route: c.req.routePath, reason: "summary_search_served", kind: "postgres", listed: found.scanned, count: sessions.length, status: 200, correlation_id: c.get("correlationId") });
        return c.json({ sessions, truncated: found.truncated, correlationId: c.get("correlationId") });
      }
      if (!deps.ch) throw unsupported("summary_search_not_configured");
      const built = buildSummarySearchQuery(deps.ch.database, { orgId: identity.orgId, workspaceId: identity.workspaceId, q, limit });
      let candidates: SummaryCandidateRow[];
      try {
        candidates = await deps.ch.select<SummaryCandidateRow>(built.query, { params: built.params, settings: { ...READ_SETTINGS }, timeoutMs: deps.timeoutMs ?? 3_000 });
      } catch (error) {
        // The table is owner-applied DDL: missing is a 501, not a 503.
        if (error instanceof ClickHouseError && error.code !== null && SUMMARY_SCHEMA_MISSING_CODES.has(error.code)) throw unsupported("summary_search_schema_missing");
        throw error;
      }
      if (candidates.length > limit + 1 || candidates.some((r) => typeof r?.source !== "string" || typeof r.session_id !== "string" || !r.source || !r.session_id))
        throw new Error("summary search candidate out of contract");
      const truncated = candidates.length > limit;
      const keys = candidates.slice(0, limit).map((r) => ({ harness: r.source, sessionId: r.session_id }));
      const keyOf = (harness: string, sessionId: string) => `${harness}\u0000${sessionId}`;
      const rank = new Map(keys.map((k, i) => [keyOf(k.harness, k.sessionId), i] as const));
      let sessions: ReturnType<typeof sessionFromDirectoryRow>[] = [];
      if (keys.length > 0) {
        const rows = await directory.list(identity.orgId, identity.workspaceId, { sessionKeys: keys, limit: keys.length });
        if (rows === null) throw unsupported("directory_not_migrated");
        for (const row of rows) if (row.org_id !== identity.orgId || row.workspace_id !== identity.workspaceId) throw new DirectoryError("tenant_mismatch");
        sessions = rows
          .filter((row) => rank.has(keyOf(row.harness, row.session_id)) && summaryMatches(row, q))
          .sort((a, b) => rank.get(keyOf(a.harness, a.session_id))! - rank.get(keyOf(b.harness, b.session_id))!)
          .map((row) => sessionFromDirectoryRow(row, { includeShortSummary: "recorded" }));
      }
      // Counts only: never the query, a session id or summary text.
      log({ route: c.req.routePath, reason: "summary_search_served", listed: keys.length, count: sessions.length, status: 200, correlation_id: c.get("correlationId") });
      return c.json({ sessions, truncated, correlationId: c.get("correlationId") });
    } catch (error) {
      return directoryFail(c, error);
    }
  });

  /**
   * GET /v1/sessions/users?workspace=&lastTsAfter=&lastTsBefore=: per-user session counts for
   * the owner-only Usage "People" table, one bounded aggregate instead of paging the list.
   * Counts the directory sessions GET /v1/sessions lists for the same lastTsAfter/lastTsBefore
   * (last activity >= after and < before; erased sessions never), once per user id of each
   * session, with the latest activity and up to 3 project ids. At most DIRECTORY_USERS_MAX
   * users, sessions desc then user id; `truncated` when there were more. Both bounds are
   * required and span at most MAX_SESSION_ACTIVITY_DAYS UTC days, as /v1/sessions/activity.
   * Owner-buffered (unpublished) sessions are not in the directory and are not counted.
   * 501 `directory_not_migrated` until migration 20261105057000 is applied, and
   * `directory_users_not_supported` on a backend without the aggregate.
   */
  app.get("/v1/sessions/users", async (c) => {
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      const directory = directoryFor(identity);
      for (const name of Object.keys(c.req.queries()))
        if (!SESSION_USERS_PARAMS.has(name)) throw unsupported(`param_${name}`);
      const rawAfter = single(c, "lastTsAfter");
      const rawBefore = single(c, "lastTsBefore");
      if (!rawAfter || !rawBefore) throw bad("lastTsAfter and lastTsBefore are required");
      const after = new Date(parseTime(rawAfter, "lastTsAfter")!);
      const before = new Date(parseTime(rawBefore, "lastTsBefore")!);
      if (after > before) throw bad("an *After bound must not be later than its *Before bound");
      const days = Math.round((Date.UTC(before.getUTCFullYear(), before.getUTCMonth(), before.getUTCDate()) - Date.UTC(after.getUTCFullYear(), after.getUTCMonth(), after.getUTCDate())) / 86_400_000) + 1;
      if (days > MAX_SESSION_ACTIVITY_DAYS) throw bad(`lastTsAfter and lastTsBefore may span at most ${MAX_SESSION_ACTIVITY_DAYS} UTC days`);
      if (!directory.users) throw unsupported("directory_users_not_supported");
      const rows = await directory.users(identity.orgId, identity.workspaceId, after, before, DIRECTORY_USERS_MAX);
      if (rows === null) throw unsupported("directory_not_migrated");
      const page = sessionUsersPage(rows, DIRECTORY_USERS_MAX);
      return c.json({ lastTsAfter: after.toISOString(), lastTsBefore: before.toISOString(), users: page.users, truncated: page.truncated });
    } catch (error) {
      return directoryFail(c, error);
    }
  });

  /**
   * GET /v1/sessions/:id/timing (relayhistory routes/recall.ts): recorded timing over the
   * whole stored session, from its canonical S3 objects (session-timing-source.ts), never
   * Neon. Same canary allowlist as the directory routes. Every case this backend cannot
   * time exactly is a 501 naming why, and Cloud reads relayhistory instead:
   *   timing_no_pointers       no Supabase pointer row (Neon may still hold the session)
   *   timing_turns_unknown     no legacy turn evidence (READ_API_TIMING_ASSUME_NO_TURNS)
   *   timing_canonical_<r>     the canonical read refused (bounds, digests, generation, deadline)
   *   timing_<r>               an input the port refuses exactly where the SQL would
   * A session whose every pointer is tombstoned is erased: the empty timing, as relayhistory
   * answers once erasure has purged its rows.
   */
  app.get("/v1/sessions/:sessionId/timing", async (c) => {
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      requireCanary(identity, "timing");
      const sources = c.req.queries("source") ?? [];
      const source = sources[0]?.trim();
      if (sources.length !== 1 || !source) throw bad("source must be supplied exactly once and be non-empty");
      const timing = deps.timing;
      if (!timing) throw unsupported("timing_not_configured");
      const sessionId = c.req.param("sessionId");
      if (!sessionId || sessionId.length > MAX_ID_CHARS) throw unsupported("timing_session_id");
      const scope: CanonicalIdentity = { orgId: identity.orgId, workspaceId: identity.workspaceId, source, sessionId };
      const state = await timing.state(scope);
      if (state.pointers === 0) throw unsupported("timing_no_pointers");
      const controller = new AbortController();
      let timer: ReturnType<typeof setTimeout> | undefined;
      let snapshot: CanonicalRows;
      if (state.live === 0) snapshot = { rows: [], legacyCoverage: { version: 1, tables: [] } };
      else {
        try {
          snapshot = await Promise.race([
            timing.source(scope, controller.signal),
            new Promise<never>((_, reject) => {
              timer = setTimeout(() => {
                // Settle the race first: aborting can reject the read synchronously.
                reject(new CanonicalReadError("deadline"));
                controller.abort();
              }, timing.deadlineMs ?? 3000);
            }),
          ]);
        } finally {
          clearTimeout(timer);
        }
      }
      const payload = timingFromCanonical(scope, snapshot, { assumeNoTurns: timing.assumeNoTurns });
      log({
        route: c.req.routePath,
        reason: state.live === 0 ? "timing_erased" : "timing_served",
        turns: snapshot.legacyCoverage ? "legacy" : "assumed_none",
        events: payload.coverage.eventCount,
        correlation_id: c.get("correlationId"),
      });
      return c.json({ ...payload, correlationId: c.get("correlationId") });
    } catch (error) {
      if (error instanceof CanonicalReadError) return fail(c, unsupported(`timing_canonical_${error.reason}`, error.details));
      if (error instanceof TimingInputError) return fail(c, unsupported(`timing_${error.reason}`));
      return fail(c, error);
    }
  });

  /**
   * GET /v1/sessions/output (relayhistory routes/recall.ts + lib/session-output.ts): the
   * workspace's agent messages and unique commits in [since, until] (inclusive), from the
   * output facts (output-backend.ts: ClickHouse, or the self-host Postgres facts), never Neon. The 400s are relayhistory's, in its
   * order. Then the canary allowlist, and a 501 for every case not answerable exactly:
   *   output_not_configured      READ_API_OUTPUT_ENABLED is off
   *   output_backfill_incomplete no backfill watermark for the workspace yet
   *   output_before_watermark    `since` is earlier than the watermark's complete_since
   *   output_session_partial     a session whose facts are inexact and whose span overlaps the window
   *   output_session_unindexed   a session with transcript events in the window and no complete
   *                              facts state (the backend's windowReadiness)
   *   output_schema_missing      the output-facts DDL (or one of its columns) is not applied
   */
  app.get("/v1/sessions/output", async (c) => {
    try {
      const identity = c.get("identity");
      if (!c.req.queries("workspace")?.length) throw bad("workspace is required");
      attestWorkspace(c, identity);
      const rawSince = c.req.query("since");
      const rawUntil = c.req.query("until");
      if (!rawSince || !rawUntil || c.req.queries("since")?.length !== 1 || c.req.queries("until")?.length !== 1)
        throw bad("since and until are required exactly once");
      const since = new Date(rawSince);
      const until = new Date(rawUntil);
      const day = 86_400_000;
      if (!Number.isFinite(since.getTime()) || !Number.isFinite(until.getTime()) || until < since ||
          Math.max(0, Math.floor(until.getTime() / day) - Math.floor(since.getTime() / day) + 1) > 366)
        throw bad("Invalid output date range");
      requireCanary(identity, "output");
      // The facts are ClickHouse tables or the self-host Postgres facts (deps.output.backend):
      // a portable search adapter cannot serve Output.
      const backend = deps.output?.backend ?? (deps.output && deps.ch ? clickhouseOutputBackend(deps.ch) : undefined);
      if (!deps.output || !backend) throw unsupported("output_not_configured");
      const opts = { settings: { ...READ_SETTINGS }, timeoutMs: deps.timeoutMs ?? 3_000 };
      let output;
      try {
        const readiness = await backend.windowReadiness(identity.orgId, identity.workspaceId, since, until, opts);
        if (readiness !== "ready") throw unsupported(`output_${readiness}`);
        output = await backend.readOutput({ orgId: identity.orgId, workspaceIds: [identity.workspaceId] }, { since, until }, opts);
      } catch (error) {
        // The fact tables are owner-applied DDL: a missing table or column is a 501, not a 500.
        if (backend.isSchemaMissing(error)) throw unsupported("output_schema_missing");
        throw error;
      }
      log({ route: c.req.routePath, reason: "output_served", correlation_id: c.get("correlationId") });
      return c.json({ since: since.toISOString(), until: until.toISOString(), output, correlationId: c.get("correlationId") });
    } catch (error) {
      return fail(c, error);
    }
  });
  /**
   * Cached brief titles for the session list (feature F2): `workspace=<the token's>` and 1 to
   * 100 repeated `key=<source>:<sessionId>` (the source is a harness name, which has no
   * colon, so the first colon splits). 100 keys of up to 255-character ids can exceed a
   * front-door URL limit (414 before auth); callers keep each URL bounded (Cloud's client
   * splits batches at 8,000 characters). Answers `{ titles: [{ source, sessionId, title }] }`:
   * a requested session with no entry has no title (none generated or backfilled, or erased).
   * It never enqueues generation. A failure is a non-2xx, never an empty 200, so a caller can
   * tell "unavailable" from "no title".
   */
  app.get("/v1/sessions/titles", async (c) => {
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      const allowed = deps.briefTitleWorkspaces;
      if (!allowed || (allowed !== "*" && !allowed.has(identity.workspaceId))) throw unsupported("brief_titles_workspace_not_enabled");
      if (!deps.briefTitles) throw unsupported("brief_titles_not_configured");
      const keys = titleKeys(c.req.queries("key") ?? []);
      const rows = await deps.briefTitles.titles(identity.orgId, identity.workspaceId, keys);
      if (rows === null) throw unsupported("brief_titles_not_migrated");
      return c.json({ titles: briefTitleEntries(rows, identity, keys), correlationId: c.get("correlationId") });
    } catch (error) {
      if (error instanceof BriefTitlesError) {
        if (error.reason === "tenant_mismatch") return fail(c, new TenantMismatchError());
        if (error.reason === "invalid_argument") return fail(c, bad("invalid session keys"));
        const correlationId = c.get("correlationId") as string;
        log({ route: c.req.routePath, reason: `brief_titles_${error.reason}`, status: 503, correlation_id: correlationId });
        return c.json({ error: { code: "backend_unavailable", message: "read backend unavailable" }, correlationId }, 503);
      }
      return fail(c, error);
    }
  });

  // 044100 (brief summary): the real /v1/sessions/output route is registered above (this branch);
  // main's notMigrated output placeholder is dropped to avoid a duplicate registration.
  app.get("/v1/sessions/:sessionId/summary", async (c) => {
    try {
      const identity=c.get("identity");
      attestWorkspace(c,identity); requireCanary(identity,"summary"); rejectUnsupported(c);
      if(!deps.briefSummary)throw unsupported("summary_not_configured");
      for(const name of Object.keys(c.req.query()))if(!["workspace","source","kind"].includes(name))throw unsupported(`param_${name}`);
      const kind=single(c,"kind")??"short";
      const fallback=deps.summaryFallback;
      if(kind!=="short"&&!(fallback&&kind==="long"))throw unsupported("summary_kind");
      const source=single(c,"source"),sessionId=c.req.param("sessionId");
      if(!source||!HARNESS_NAME.test(source)||!sessionId||sessionId.length>MAX_ID_CHARS)throw bad("invalid session key");
      // Always first, also for kind=long: its tenant scope, alias and history refusals are the
      // fallback's authority too (summary-fallback.ts), so a refused key never reaches it.
      const rows=await deps.briefSummary.read(identity.orgId,identity.workspaceId,source,sessionId);
      if(rows===null)throw unsupported("summary_not_migrated");
      if(!fallback)return c.json({summary:briefSummaryResponse(rows,{...identity,source,sessionId})});
      // Flag on: the inner `summary` keeps exactly today's keys; provenance is beside it.
      if(kind==="short"&&rows.length>0) {
        const brief=briefSummaryResponse(rows,{...identity,source,sessionId});
        return c.json({summary:brief,provenance:{source:"session_brief",kind:"short",generatedAt:brief.status==="ready"?brief.builtAt:null,revision:null,truncated:false}});
      }
      const ready=await fallback.read({orgId:identity.orgId,workspaceId:identity.workspaceId,source,sessionId},kind as "short"|"long");
      return c.json(ready?sessionSummaryBody(ready):{summary:{status:"empty",kind,state:null},provenance:null});
    } catch(error) {
      if(error instanceof SummaryFallbackError) {
        if(error.reason==="tenant_mismatch")return fail(c,new TenantMismatchError());
        if(error.reason==="not_configured")return fail(c,unsupported("summary_fallback_not_configured"));
        // One line, reason code only (no ids beyond the request line's, no key material).
        const correlationId=c.get("correlationId") as string;
        const reason=error.reason==="decrypt_failed"?"summary_decrypt_failed":`summary_fallback_${error.reason}`;
        log({route:c.req.routePath,reason,status:503,correlation_id:correlationId});
        return c.json({error:{code:"backend_unavailable",message:"read backend unavailable",...(error.reason==="decrypt_failed"?{reason}:{})},correlationId},503);
      }
      if(error instanceof BriefSummaryError) {
        if(error.reason==="tenant_mismatch")return fail(c,new TenantMismatchError());
        if(error.reason==="invalid_argument")return fail(c,bad("invalid session key"));
        if(error.reason==="unqualified")return fail(c,unsupported("summary_unqualified"));
        return c.json({error:{code:"backend_unavailable",message:"read backend unavailable"},correlationId:c.get("correlationId")},503);
      }
      return fail(c,error);
    }
  });

  /**
   * GET /v1/sessions/:sessionId/sources?workspace=: READ_API_SESSION_SOURCES_ENABLED=true only
   * (deps.sessionSources). The distinct harnesses (`source`) holding a live (`deleted_at IS NULL`)
   * `sessions.session_index` row for this session id in the token's org and attested workspace,
   * deduplicated and sorted by name, at most SESSION_SOURCES_MAX: `{"sessionId","sources":[...]}`.
   * Zero = unknown here (never published, erased, or owner-buffered only: buffered sessions have
   * no pointer row), still a 200, as the directory list answers an empty page; one = exactly one
   * source; more = ambiguous. One indexed statement, no paging. Order: the flag (501
   * `sources_not_configured`), the workspace attestation (403), the directory canary (501
   * `directory_workspace_not_enabled`), parameters (501 `param_<name>`), the id (400), then the
   * read; the bearer's 401 precedes all of them, so nothing about another workspace is revealed.
   * With the self-host operator erase fence configured, a source is dropped when any form of its
   * key is fenced (the requested id, and each physical and source id its live rows hold); the
   * checks run one after another on the request's runner, never in parallel.
   */
  app.get("/v1/sessions/:sessionId/sources", async (c) => {
    try {
      const identity = c.get("identity");
      // Flag first: off answers exactly the not-configured 501, whatever the request says.
      const reader = deps.sessionSources;
      if (!reader) throw unsupported("sources_not_configured");
      attestWorkspace(c, identity);
      requireCanary(identity, "directory");
      for (const name of Object.keys(c.req.query())) if (name !== "workspace") throw unsupported(`param_${name}`);
      const sessionId = c.req.param("sessionId");
      if (!sessionId || sessionId.length > MAX_ID_CHARS) throw bad("sessionId is not valid");
      const rows = await reader(identity.orgId, identity.workspaceId, sessionId);
      if (rows.length > SESSION_SOURCES_MAX) throw new Error("session sources out of contract");
      for (const row of rows) {
        if (row.org_id !== identity.orgId || row.workspace_id !== identity.workspaceId) throw new TenantMismatchError();
        if (typeof row.harness !== "string" || !HARNESS_NAME.test(row.harness)) throw new Error("session sources out of contract");
      }
      const ids = new Map<string, Set<string>>();
      for (const row of rows) {
        const forms = ids.get(row.harness) ?? new Set([sessionId]);
        for (const id of [...(Array.isArray(row.session_ids) ? row.session_ids : []), ...(Array.isArray(row.canonical_ids) ? row.canonical_ids : [])])
          if (typeof id === "string" && id !== "") forms.add(id);
        ids.set(row.harness, forms);
      }
      // Byte order, as the statement's ORDER BY harness COLLATE "C" (harness names are ASCII).
      let sources = [...ids.keys()].sort();
      const erased = deps.operatorErased;
      if (erased) {
        const kept: string[] = [];
        for (const source of sources) {
          let fenced = false;
          for (const id of ids.get(source)!) {
            if (await erased({ orgId: identity.orgId, workspaceId: identity.workspaceId, source, sessionId: id })) { fenced = true; break; }
          }
          if (!fenced) kept.push(source);
        }
        sources = kept;
      }
      // Counts only, never the session id or a source name.
      log({ route: c.req.routePath, reason: "session_sources_served", count: sources.length, status: 200, correlation_id: c.get("correlationId") });
      return c.json({ sessionId, sources });
    } catch (error) {
      return fail(c, error);
    }
  });

  /** The share routes' common refusals, after their flag: workspace, canary, parameters, source, id, user. */
  function shareKey(c: Context, identity: VerifiedIdentity, params: ReadonlySet<string>) {
    if (!single(c, "workspace")) throw bad("workspace must be given exactly once");
    attestWorkspace(c, identity);
    requireCanary(identity, "directory");
    if (Object.keys(c.req.query()).some((name) => !params.has(name))) throw bad(`only ${[...params].join(", ")} are accepted`);
    const source = single(c, "source");
    if (!source || !HARNESS_NAME.test(source)) throw bad("source must be given exactly once and be a harness name");
    const sessionId = c.req.param("sessionId") ?? "";
    // The bound and the alphabet of sessions.ingest_identifier: a refusal here is the caller's, not an outage.
    // eslint-disable-next-line no-control-regex
    if (!sessionId || new TextEncoder().encode(sessionId).length > 512 || /[\u0000-\u001f\u007f]/u.test(sessionId)) throw bad("sessionId is not valid");
    if (!identity.userId) throw new HttpError(403, "forbidden", "token carries no user");
    return { orgId: identity.orgId, workspaceId: identity.workspaceId, userId: identity.userId, source, sessionId };
  }

  /**
   * GET /v1/sessions/:sessionId/share-check?workspace=&source= (deps.sessionShareCheck): may the
   * token's user share exactly this session? Answers {"sessionId","source","eligible":true}, or
   * `eligible:false` with `reason` not_owner | multiple_owners | not_found. Unknown, erased, fenced
   * and deselected are one indistinguishable not_found. Order: the flag (501), the workspace (403),
   * the directory canary (501), parameters and id (400), then one read. Identity comes only from the
   * token; any parameter but the two is a 400. Ownership that cannot be proven is a 503.
   */
  app.get("/v1/sessions/:sessionId/share-check", async (c) => {
    try {
      const identity = c.get("identity");
      const check = deps.sessionShareCheck;
      if (!check) throw unsupported("share_check_not_configured");
      const key = shareKey(c, identity, SHARE_CHECK_PARAMS);
      const { sessionId, source } = key;
      const verdict = await check(key);
      // The verdict only: never a session, source or user id.
      log({ route: c.req.routePath, reason: "share_check_served", verdict, status: 200, correlation_id: c.get("correlationId") });
      return c.json(verdict === "eligible" ? { sessionId, source, eligible: true } : { sessionId, source, eligible: false, reason: verdict });
    } catch (error) {
      return fail(c, error);
    }
  });

  /**
   * GET /v1/sessions/:sessionId/share-transcript?workspace=&source=&limit=&cursor= (deps.sessionShareTranscript): one
   * page of a session's transcript for a public link, with the proof that every stored line behind it is the caller's.
   * A refusal is a 200 with `eligible:false`; a session that changed under a cursor is a 409 and the reader starts
   * again; anything that could not be decided is a 503. Title, summaries and analysis are stated as not available.
   */
  app.get("/v1/sessions/:sessionId/share-transcript", async (c) => {
    try {
      const identity = c.get("identity");
      const read = deps.sessionShareTranscript;
      if (!read) throw unsupported("share_transcript_not_configured");
      const key = shareKey(c, identity, SHARE_TRANSCRIPT_PARAMS);
      const { sessionId, source } = key;
      const cursor = single(c, "cursor");
      if (cursor === "") throw bad("cursor is not valid");
      const result = await read({ ...key, limit: clampLimit(single(c, "limit"), EVENTS_DEFAULT_LIMIT, EVENTS_MAX_LIMIT), ...(cursor !== undefined ? { cursor } : {}), signal: c.req.raw.signal }).catch((error: unknown) => {
        const name = (error as Error | undefined)?.name;
        if (name === "share_cursor_invalid") throw bad("cursor is not valid");
        if (name === "share_generation_changed") throw new HttpError(409, "share_generation_changed", "the session changed; restart without a cursor", "share_generation_changed");
        throw error;
      });
      log({ route: c.req.routePath, reason: "share_transcript_served", verdict: result.eligible ? "eligible" : result.reason, events: result.eligible ? result.events.length : 0, status: 200, correlation_id: c.get("correlationId") });
      if (!result.eligible) return c.json({ sessionId, source, eligible: false, reason: result.reason });
      const none = { status: "not_available" as const };
      return c.json({
        sessionId, source, eligible: true, generation: result.generation,
        // What is stored now. Whether the session is still being uploaded is not known to this read.
        uploadState: "unknown", title: null,
        summary: { short: none, long: none }, analysis: none, events: result.events, nextCursor: result.nextCursor,
      });
    } catch (error) {
      return fail(c, error);
    }
  });

  /**
   * GET /v1/sessions/:id/turns and /metadata (relayhistory routes/turns.ts): the relay
   * session journal from canonical S3 (session-turns-source.ts), never Neon. Same canary
   * allowlist. `source` is optional, as relayhistory's (its first value; empty = none).
   * Every case not answerable exactly is a 501 Cloud falls back on:
   *   turns_no_pointers           no Supabase pointer (Neon may still hold the turns)
   *   turns_harness_bound         more harness scopes than one read may open
   *   turns_unknown               a scope without the legacy export's coverage marker
   *   turns_truncated             an exported string the export had to cut
   *   turns_attribution           a live untagged turn whose source needs Neon's events
   *   turns_canonical_<r>         the canonical read refused (bounds, digests, deadline)
   * Erased (every pointer tombstoned): no turns, and metadata's 404, as relayhistory
   * answers after erasure purged the rows (0074).
   */
  const sessionTurns = async (c: Context, identity: VerifiedIdentity) => {
    attestWorkspace(c, identity);
    requireCanary(identity, "turns");
    const turns = deps.turns;
    if (!turns) throw unsupported("turns_not_configured");
    const sessionId = c.req.param("sessionId");
    if (!sessionId || sessionId.length > MAX_ID_CHARS) throw unsupported("turns_session_id");
    const source = c.req.query("source") || undefined;
    if (source !== undefined && source.length > MAX_ID_CHARS) throw unsupported("turns_source");
    const scope = { orgId: identity.orgId, workspaceId: identity.workspaceId, sessionId };
    const states = await turns.harnesses(scope);
    if (states.length > MAX_TURN_HARNESSES) throw unsupported("turns_harness_bound");
    const selected = source === undefined ? states : states.filter((h) => h.harness === source);
    const ob = ownerBufferedFor(identity);
    const bufferedSources = ob
      ? source === undefined
        ? (await bufferedDetail(c, () => readOwnerBufferedTurnSources(ob, bufferedScope(identity), sessionId)))?.sources ?? []
        : [source]
      : [];
    if (bufferedSources.length > MAX_TURN_HARNESSES) throw unsupported("turns_harness_bound");
    if (!selected.some((h) => h.pointers > 0)) {
      // Owner-only buffered (flag on): exact-session discovery is independent of the directory,
      // so a source-free SessionClient read can see its just-accepted turn without listing the
      // turn-only session.
      if (ob) {
        const rows: Record<string, unknown>[] = [];
        let erased = false;
        for (const bufferedSource of bufferedSources) {
          const served = await bufferedTurns(c, identity, ob, sessionId, bufferedSource);
          if (!served) continue;
          erased ||= served.erased;
          rows.push(...served.rows);
        }
        if (erased || rows.length > 0) {
          rows.sort((a, b) => Number(a.turn_index) - Number(b.turn_index)
            || String(a.source).localeCompare(String(b.source)) || String(a.id).localeCompare(String(b.id)));
          return { erased, rows: erased ? [] : rows, buffered: true };
        }
      }
      throw unsupported("turns_no_pointers");
    }
    const live = selected.filter((h) => h.live > 0);
    if (live.length === 0) return { rows: [] as Record<string, unknown>[], erased: true, buffered: false };
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const snapshots = await Promise.race([
        Promise.all(live.map(async (h) => ({ harness: h.harness, snapshot: await turns.source({ ...scope, source: h.harness }, controller.signal) }))),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(new CanonicalReadError("deadline"));
            controller.abort();
          }, turns.deadlineMs ?? 3000);
        }),
      ]);
      let rows = turnRows(scope, snapshots, source, { assumeNoLegacy: turns.assumeNoLegacy === true });
      let buffered = false;
      if (ob) {
        for (const bufferedSource of bufferedSources) {
          const served = await bufferedTurns(c, identity, ob, sessionId, bufferedSource);
          if (!served) continue;
          if (served.erased) return { rows: [] as Record<string, unknown>[], erased: true, buffered: true };
          if (served.rows.length > 0) {
            rows = mergeTurnRows([...rows, ...served.rows]);
            buffered = true;
          }
        }
      }
      return { rows, erased: false, buffered };
    } finally {
      clearTimeout(timer);
    }
  };
  registerRelayfactsRoutes(app as never, deps.relayfacts, {
    guard: (c) => {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      requireCanary(identity, "relayfacts");
      rejectUnsupported(c);
      return identity;
    },
    single,
    bad,
    unsupported,
    fail,
  });

  const turnsFail = (c: Context, error: unknown) => {
    if (error instanceof CanonicalReadError) return fail(c, unsupported(`turns_canonical_${error.reason}`, error.details));
    if (error instanceof TurnsInputError) return fail(c, unsupported(error.reason.startsWith("turns_") ? error.reason : `turns_${error.reason}`));
    // A malformed canonical row (canonical-legacy.ts / canonical-turns.ts) is not answerable exactly.
    if (error instanceof Error && /^canonical (legacy evidence|live turn) invalid$/u.test(error.message)) return fail(c, unsupported("turns_canonical_invalid"));
    return fail(c, error);
  };

  app.get("/v1/sessions/:sessionId/turns", async (c) => {
    try {
      const identity = c.get("identity");
      const { rows, erased, buffered } = await sessionTurns(c, identity);
      if (buffered) c.header(BUFFERED_HEADER, "1");
      const body = { sessionId: c.req.param("sessionId"), turns: turnsResponse(rows), correlationId: c.get("correlationId") };
      log({ route: c.req.routePath, reason: erased ? "turns_erased" : "turns_served", turns: body.turns.length, correlation_id: c.get("correlationId") });
      return c.json(body);
    } catch (error) {
      return turnsFail(c, error);
    }
  });

  app.get("/v1/sessions/:sessionId/metadata", async (c) => {
    try {
      const identity = c.get("identity");
      const sessionId = c.req.param("sessionId");
      const { rows, erased, buffered } = await sessionTurns(c, identity);
      if (buffered) c.header(BUFFERED_HEADER, "1");
      const metadata = metadataResponse(rows);
      log({ route: c.req.routePath, reason: erased ? "metadata_erased" : metadata ? "metadata_served" : "metadata_none", correlation_id: c.get("correlationId") });
      if (!metadata)
        return c.json({ error: { code: "not_found", message: `No conversation turns found for session ${sessionId}` }, correlationId: c.get("correlationId") }, 404);
      return c.json(metadata);
    } catch (error) {
      return turnsFail(c, error);
    }
  });
  /**
   * GET /v1/digest/daily (relayhistory routes/digest.ts): one civil day's rollup from the
   * output facts (digest-backend.ts: ClickHouse, or the self-host Postgres facts) and the directory, plus the cached model narrative, never Neon. The 400s
   * are resolveDayWindow's (ported verbatim). A workspace off the allowlist, or a backend not
   * ready, is a 501 naming why:
   *   digest_not_configured       READ_API_DIGEST_ENABLED is off
   *   digest_backfill_incomplete  no output-facts watermark for the workspace yet
   *   digest_before_watermark     the day starts before the watermark's complete_since
   *   digest_session_partial      an inexact session whose facts span overlaps the day
   *   digest_session_unindexed    a session with transcript events in the day and no complete facts state
   *   digest_schema_missing       the output-facts DDL (or a v4 column) is not applied
   *   digest_directory_unavailable the day has sessions and the directory cannot list them
   * Once served, every narrative outcome is a 200 (`narrative.unavailable`), including a
   * miss the Worker could not fill within the deadline. `refresh=true` regenerates.
   * stats.outcomes.reverted is omitted (0, declared in X-Sessions-Digest-Omitted).
   */
  app.get("/v1/digest/daily", async (c) => {
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      let window;
      try {
        window = resolveDayWindow(c.req.query("date"), c.req.query("tz"));
      } catch (error) {
        if (error instanceof DigestInputError) throw bad(error.message);
        throw error;
      }
      const projectId = c.req.query("project")?.trim() || null;
      const refresh = c.req.query("refresh") === "true";
      requireCanary(identity, "digest");
      // The digest reads the ClickHouse facts or the self-host Postgres facts
      // (deps.digest.backend): a portable search adapter cannot serve it.
      const backend = deps.digest?.backend ?? (deps.digest && deps.ch ? clickhouseDigestBackend(deps.ch) : undefined);
      if (!deps.digest || !backend) throw unsupported("digest_not_configured");
      const opts = { settings: { ...READ_SETTINGS }, timeoutMs: deps.timeoutMs ?? 3_000 };
      let digest;
      try {
        // Exactly the stats window, half-open [since, until), so no event the stats count escapes
        // the readiness check (an event at until - 0.5 ms is in both).
        const readiness = await backend.windowReadiness(identity.orgId, identity.workspaceId, window.since, window.until, { ...opts, untilExclusive: true });
        if (readiness !== "ready") throw unsupported(`digest_${readiness}`);
        digest = await backend.buildDailyDigest(deps.directory, { orgId: identity.orgId, workspaceId: identity.workspaceId, since: window.since, until: window.until, projectId }, opts);
      } catch (error) {
        if (backend.isSchemaMissing(error)) throw unsupported("digest_schema_missing");
        throw error;
      }
      const statsHash = await computeStatsHash(digest, identity.workspaceId);
      const narrative = await resolveDigestNarrative(deps.digest, {
        orgId: identity.orgId, workspaceId: identity.workspaceId, day: window.date, tz: window.tz, projectId, statsHash, refresh,
      }, digest);
      c.header("X-Sessions-Digest-Omitted", DIGEST_OMITTED_FIELDS.join(","));
      log({ route: c.req.routePath, reason: "digest_served", narrative: narrative.unavailable ?? (narrative.cached ? "cached" : "generated"), correlation_id: c.get("correlationId") });
      return c.json({
        date: window.date,
        tz: window.tz,
        window: { since: window.since.toISOString(), until: window.until.toISOString() },
        scope: { projectId },
        stats: digest.stats,
        projects: digest.projects,
        epics: digest.epics,
        sessions: digest.sessions,
        narrative,
        correlationId: c.get("correlationId"),
      });
    } catch (error) {
      if (error instanceof DigestDirectoryUnavailable) return fail(c, unsupported("digest_directory_unavailable"));
      if (error instanceof DirectoryError) return directoryFail(c, error);
      return fail(c, error);
    }
  });

  /**
   * Deterministic coordination findings from the same facts and readiness authority as the
   * digest. Incomplete facts are an honest 200 with partial/unknown coverage, never findings
   * presented as exhaustive. No transcript body is read or returned.
   */
  app.get("/v1/coordination/overlaps", async (c) => {
    if (deps.coordination?.enabled !== true)
      return c.json({ error: "coordination_overlaps_disabled" }, 404);
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      requireCanary(identity, "coordination");
      const now = Date.now();
      const untilRaw = single(c, "until");
      const sinceRaw = single(c, "since");
      const untilMs = untilRaw === undefined ? now : parseTime(untilRaw, "until")!;
      const sinceMs = sinceRaw === undefined ? untilMs - 7 * 24 * 60 * 60 * 1_000 : parseTime(sinceRaw, "since")!;
      if (sinceMs >= untilMs) throw bad("since must be before until");
      if (untilMs - sinceMs > 31 * 24 * 60 * 60 * 1_000) throw bad("window must not exceed 31 days");
      const limitRaw = single(c, "limit");
      const limit = limitRaw === undefined ? 50 : Number(limitRaw);
      if (!Number.isInteger(limit) || limit < 1 || limit > 200) throw bad("limit must be an integer from 1 to 200");
      const projectId = single(c, "project")?.trim() || null;
      const since = new Date(sinceMs), until = new Date(untilMs);
      const backend = deps.coordination.backend ?? (deps.ch ? clickhouseCoordinationBackend(deps.ch, deps.liveness) : undefined);
      if (!backend) throw new HttpError(503, "backend_unavailable", "read backend unavailable");
      const opts = { settings: { ...READ_SETTINGS }, timeoutMs: deps.timeoutMs ?? 3_000 };
      let readiness: Awaited<ReturnType<CoordinationBackend["windowReadiness"]>> = "ready";
      let schemaMissing = false;
      try {
        const evidenceSince = new Date(since.getTime() - COORDINATION_EVIDENCE_LOOKBACK_MS);
        readiness = await backend.windowReadiness(identity.orgId, identity.workspaceId, evidenceSince, until, { ...opts, untilExclusive: true });
      } catch (error) {
        if (backend.isSchemaMissing(error)) schemaMissing = true;
        else throw error;
      }
      let facts = { lanes: [], sessionsTruncated: 0, notes: [] } as Awaited<ReturnType<CoordinationBackend["readFacts"]>>;
      if (!schemaMissing) {
        try {
          facts = await backend.readFacts(deps.directory, {
            orgId: identity.orgId, workspaceId: identity.workspaceId, since, until, projectId,
          }, opts);
        } catch (error) {
          if (backend.isSchemaMissing(error)) schemaMissing = true;
          else throw error;
        }
      }
      const notes = [
        ...(schemaMissing ? ["coordination facts schema is unavailable"] : []),
        ...(readiness === "ready" ? [] : [`facts readiness: ${readiness}`]),
        ...facts.notes,
      ];
      const status = schemaMissing ? "unknown" as const
        : readiness !== "ready" || facts.sessionsTruncated > 0 || facts.notes.some((n) => n.includes("directory unavailable")) ? "partial" as const
        : "complete" as const;
      const detected = detectCoordination({
        workspaceId: identity.workspaceId,
        window: { since: since.toISOString(), until: until.toISOString() },
        lanes: facts.lanes,
      }, { limit });
      log({ route: c.req.routePath, reason: "coordination_overlaps_served", coverage: status, findings: detected.findings.length, correlation_id: c.get("correlationId") });
      return c.json({
        contract: "coordination-overlaps/1",
        window: { since: since.toISOString(), until: until.toISOString() },
        generatedAt: new Date().toISOString(),
        detector: detected.detector,
        coverage: {
          status,
          sessionsConsidered: facts.lanes.length,
          sessionsTruncated: facts.sessionsTruncated,
          notes: [...new Set(notes)],
        },
        summary: detected.summary,
        findings: detected.findings,
      });
    } catch (error) {
      if (error instanceof DirectoryError) return directoryFail(c, error);
      return fail(c, error);
    }
  });

  /**
   * Live coordination advisories, pull side (docs/coordination-live-advisories.md). The workspace
   * comes from the verified identity; `source` and `sessionId` select the recipient's rows. The GET
   * serves pending or delivered rows (oldest first, at most 10; with READ_API_ADVISORY_PRIORITY_ENABLED, priority
   * first through 062190, with the oldest-first v1 as the fallback); the ack is the only write.
   */
  const advisoriesDisabled = (c: Context) => fail(c, unsupported("advisories_disabled"));
  const recipientOf = (identity: VerifiedIdentity, source: unknown, sessionId: unknown) => {
    if (typeof source !== "string" || source === "" || source.length > 64) throw bad("source must be given exactly once");
    if (typeof sessionId !== "string" || sessionId === "" || sessionId.length > 256) throw bad("sessionId must be given exactly once");
    return { orgId: identity.orgId, workspaceId: identity.workspaceId, source, sessionId };
  };
  // Instance switch on without 062220 applied: the 503 (no fallback) is logged naming the missing function.
  const missing = (c: Context, error: unknown, reason: string) => {
    if ((error as { code?: string })?.code === "42883")
      log({ route: c.req.routePath, reason, error_code: "42883", status: 503, correlation_id: c.get("correlationId") });
    return error;
  };
  const exactlyOnce = (c: Context, name: string) => {
    const all = c.req.queries(name);
    if (!all || all.length !== 1) throw bad(`${name} must be given exactly once`);
    return all[0];
  };

  app.get("/v1/coordination/advisories", async (c) => {
    const advisories = deps.coordinationAdvisories;
    if (advisories?.enabled !== true) return advisoriesDisabled(c);
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      requireCanary(identity, "coordination");
      rejectUnsupported(c);
      const recipient = recipientOf(identity, exactlyOnce(c, "source"), exactlyOnce(c, "sessionId"));
      const status = single(c, "status") ?? "pending";
      if (status !== "pending") throw bad("status must be pending");
      const instance = deps.advisoryInstance === true;
      if (instance && !advisories.source.pendingInstances) throw new Error("coordination advisories: the instance reader is not wired");
      const rows = instance
        ? await advisories.source.pendingInstances!(recipient).catch((error: unknown) => { throw missing(c, error, "coordination_advisories_pending_for_v3_missing"); })
        : await advisories.source.pending(recipient);
      log({ route: c.req.routePath, reason: "coordination_advisories_served", findings: rows.length, correlation_id: c.get("correlationId") });
      return c.json({
        contract: instance ? ADVISORIES_INSTANCE_CONTRACT : ADVISORIES_CONTRACT,
        advisories: rows.slice(0, 10).map((row) => advisoryItem(row, deps.advisoryNotifyRows, deps.advisoryPriority === true, instance)),
        nextCursor: null,
      });
    } catch (error) {
      return fail(c, error);
    }
  });

  app.post("/v1/coordination/advisories/:advisoryId/ack",
    bodyLimit({ maxSize: ADVISORY_ACK_MAX_BODY_BYTES, onError: (c) => c.json({ error: { code: "body_too_large", message: "body is too large" }, correlationId: c.get("correlationId") }, 413) }),
    async (c) => {
      const advisories = deps.coordinationAdvisories;
      if (advisories?.enabled !== true) return advisoriesDisabled(c);
      try {
        const identity = c.get("identity");
        attestWorkspace(c, identity);
        requireCanary(identity, "coordination");
        rejectUnsupported(c);
        const advisoryId = c.req.param("advisoryId");
        if (!/^[0-9a-f]{16,64}$/u.test(advisoryId)) throw new HttpError(404, "not_found", "advisory not found");
        let body: unknown;
        try {
          body = await c.req.json();
        } catch {
          throw bad("body must be JSON");
        }
        if (typeof body !== "object" || body === null || Array.isArray(body)) throw bad("body must be a JSON object");
        const instance = deps.advisoryInstance === true;
        const { source, sessionId, ...rest } = body as Record<string, unknown>;
        // Switch off: `incarnation` is an unknown key like any other (the pre-062220 400).
        const { incarnation: given, ...others } = rest;
        const incarnation = instance ? given : undefined;
        if (Object.keys(instance ? others : rest).length > 0) throw bad(instance ? "body accepts source, sessionId and incarnation only" : "body accepts source and sessionId only");
        const recipient = recipientOf(identity, source, sessionId);
        // Instance switch on and an incarnation given: ack exactly that instance (062220 ack_v2). Absent or null (a
        // legacy row's item carries null): the v1 ack below, which matches legacy rows only.
        if (incarnation !== undefined && incarnation !== null) {
          if (typeof incarnation !== "string" || !ADVISORY_INCARNATION.test(incarnation)) throw bad("incarnation must be a UUID");
          if (!advisories.source.ackInstance) throw new Error("coordination advisories: the instance ack is not wired");
          const result = await advisories.source.ackInstance(recipient, advisoryId, incarnation.toLowerCase())
            .catch((error: unknown) => { throw missing(c, error, "coordination_advisories_ack_v2_missing"); });
          // 404 whether the id is unknown, another recipient's, a legacy row, or a stale instance: nothing is disclosed.
          if (result === "no_match") throw new HttpError(404, "not_found", "advisory not found");
          log({ route: c.req.routePath, reason: result === "acked" ? "coordination_advisory_acked" : "coordination_advisory_already_acked", correlation_id: c.get("correlationId") });
          return c.json({ contract: ADVISORIES_INSTANCE_CONTRACT, result }, 200);
        }
        // 404 whether the id is unknown or belongs to another recipient: nothing is disclosed.
        if (!(await advisories.source.ack(recipient, advisoryId))) throw new HttpError(404, "not_found", "advisory not found");
        log({ route: c.req.routePath, reason: "coordination_advisory_acked", correlation_id: c.get("correlationId") });
        return c.body(null, 204);
      } catch (error) {
        return fail(c, error);
      }
    });

  /**
   * Session Intelligence, the workspace view (docs/session-intel-workspace-api.md): open advisories, active
   * sessions with their current intents, and recent handoffs, with a coverage object. Auth and scope as the
   * advisories GET: the workspace attested from the token, the `coordination` canary, no other parameter. A
   * failed claims read degrades the view (the coverage says so); every other failure fails it.
   */
  app.get("/v1/session-intel/workspace", async (c) => {
    const intel = deps.sessionIntel;
    if (intel?.enabled !== true) return fail(c, unsupported("session_intel_disabled"));
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      requireCanary(identity, "coordination");
      rejectUnsupported(c);
      for (const name of Object.keys(c.req.query())) if (name !== "workspace") throw unsupported(`param_${name}`);
      const correlationId = c.get("correlationId");
      const view = await workspaceView({
        orgId: identity.orgId, workspaceId: identity.workspaceId, now: Date.now(), source: intel.source, directory: deps.directory,
        shortSummary: deps.listShortSummary === true,
        ...(deps.advisoryNotifyRows ? { notifyRows: deps.advisoryNotifyRows } : {}),
        ...(deps.advisoryPriority === true ? { priority: true } : {}),
        log: (fields) => log({ route: c.req.routePath, ...fields, correlation_id: correlationId }),
      });
      // Counts only, never an id or a title.
      log({
        route: c.req.routePath, reason: "session_intel_served", alerts: view.alerts.length, status_sessions: view.status.length,
        handoffs: view.handoffs.length, claims_available: view.coverage.sessionsWithClaims !== null, correlation_id: correlationId,
      });
      return c.json(view);
    } catch (error) {
      if (error instanceof SessionIntelUnsupported) return fail(c, unsupported(error.reason));
      return directoryFail(c, error);
    }
  });

  /**
   * Work groups v1: a snapshot-pinned, viewer-filtered graph. Authorization and the coordination canary are
   * rechecked on every page; the authenticated cursor binds the current authorization revision and snapshot.
   */
  app.get("/v1/session-intel/work-groups", async (c) => {
    const groups = deps.workGroups;
    if (groups?.enabled !== true) return fail(c, unsupported("work_groups_disabled"));
    try {
      const identity = c.get("identity");
      attestWorkspace(c, identity);
      requireCanary(identity, "coordination");
      const workspaces = groups.workspaces;
      if (!workspaces || (workspaces !== "*" && !workspaces.has(identity.workspaceId)))
        throw unsupported("work_groups_workspace_not_enabled");
      rejectUnsupported(c, ["cursor"]);
      for (const name of Object.keys(c.req.query())) if (name !== "workspace" && name !== "cursor") throw unsupported(`param_${name}`);
      const cursor = single(c, "cursor");
      if (cursor === "") throw bad("cursor must not be empty");
      const view = await workGroupsView({
        orgId: identity.orgId,
        workspaceId: identity.workspaceId,
        viewer: identity.userId,
        scope: [...new Set(identity.scopes)].sort().join(" "),
        ...(cursor ? { cursor } : {}),
        source: groups.source,
        cursorKey: groups.cursorKey,
        now: (groups.now ?? Date.now)(),
        ...(groups.cursorTtlMs === undefined ? {} : { cursorTtlMs: groups.cursorTtlMs }),
      });
      log({
        route: c.req.routePath,
        reason: "work_groups_served",
        groups: view.groups.length,
        continued: cursor !== undefined,
        has_more: view.nextCursor !== null,
        correlation_id: c.get("correlationId"),
      });
      return c.json(view);
    } catch (error) {
      if (error instanceof WorkGroupsNotConfigured)
        return fail(c, new HttpError(404, "not_found", "work groups are not configured", "work_groups_not_configured"));
      if (error instanceof WorkGroupsCursorError) {
        const expired = error.reason === "expired";
        return fail(c, new HttpError(
          expired ? 410 : 409,
          expired ? "cursor_expired" : "cursor_conflict",
          expired ? "work groups cursor has expired" : "work groups cursor is not valid for this traversal",
          `work_groups_cursor_${error.reason}`,
        ));
      }
      return directoryFail(c, error);
    }
  });

  /** Exact, caller-scoped batch visibility for relay_tasks. Hidden rows are never described or echoed. */
  app.post(
    SESSION_VISIBILITY_PATH,
    bodyLimit({
      maxSize: SESSION_VISIBILITY_BODY_MAX_BYTES,
      onError: (c) => c.json({ error: { code: "body_too_large", message: "body is too large" }, correlationId: c.get("correlationId") }, 413),
    }),
    async (c) => {
      const visibility = deps.sessionVisibility;
      if (visibility?.enabled !== true) return fail(c, unsupported("session_visibility_disabled"));
      try {
        const identity = c.get("identity");
        if (c.req.url.includes("?")) throw bad("query parameters are not accepted");
        let raw: unknown;
        try { raw = await c.req.json(); }
        catch { throw bad("body must be valid JSON"); }
        if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw bad("body must be an object");
        const body = raw as Record<string, unknown>;
        if (typeof body.workspace !== "string" || body.workspace.length === 0 || body.workspace !== identity.workspaceId)
          throw new HttpError(403, "forbidden", "workspace does not match the token");
        requireCanary(identity, "coordination");
        const workspaces = visibility.workspaces;
        if (!workspaces || (workspaces !== "*" && !workspaces.has(identity.workspaceId)))
          throw unsupported("work_groups_workspace_not_enabled");
        if (Object.keys(body).some((key) => key !== "workspace" && key !== "sessions"))
          throw bad("body has unsupported fields");
        if (!Array.isArray(body.sessions) || body.sessions.length > SESSION_VISIBILITY_MAX_REFS)
          throw bad(`sessions must contain at most ${SESSION_VISIBILITY_MAX_REFS} items`);
        const control = /[\u0000-\u001f\u007f]/u;
        const sessions: SessionVisibilityRef[] = [];
        const seen = new Set<string>();
        for (const item of body.sessions) {
          if (!item || typeof item !== "object" || Array.isArray(item)) throw bad("each session must be an object");
          const ref = item as Record<string, unknown>;
          if (Object.keys(ref).some((key) => key !== "source" && key !== "sessionId") ||
              typeof ref.source !== "string" || ref.source.length < 1 || ref.source.length > 64 || control.test(ref.source) ||
              typeof ref.sessionId !== "string" || ref.sessionId.length < 1 || ref.sessionId.length > 255 || control.test(ref.sessionId))
            throw bad("each session must contain a valid source and sessionId");
          const key = `${ref.source.length}:${ref.source}${ref.sessionId}`;
          if (!seen.has(key)) {
            seen.add(key);
            sessions.push({ source: ref.source, sessionId: ref.sessionId });
          }
        }
        if (sessions.length === 0) {
          log({ route: c.req.routePath, reason: "session_visibility_served", asked: 0, visible: 0, correlation_id: c.get("correlationId") });
          return c.json({ visible: [] });
        }
        const rows = await visibility.source.visible({
          orgId: identity.orgId,
          workspaceId: identity.workspaceId,
          viewer: identity.userId,
          sessions,
        });
        if (rows === null)
          return fail(c, new HttpError(404, "not_found", "session visibility is not configured", "session_visibility_not_configured"));
        const visibleKeys = new Set(rows.map((ref) => `${ref.source.length}:${ref.source}${ref.sessionId}`));
        const visible = sessions.filter((ref) => visibleKeys.has(`${ref.source.length}:${ref.source}${ref.sessionId}`));
        log({
          route: c.req.routePath,
          reason: "session_visibility_served",
          asked: sessions.length,
          visible: visible.length,
          correlation_id: c.get("correlationId"),
        });
        return c.json({ visible });
      } catch (error) {
        return directoryFail(c, error);
      }
    },
  );

  // Babysitter evidence (Neon GET /v1/delivery/records parity for session_lineage /
  // turn_receipt; babysitter-evidence.ts). Tenant from the verified identity, as Neon's
  // auth context; default off (501 until the worker wires the deps).
  app.get("/v1/delivery/records", async (c) => {
    const correlationId = c.get("correlationId");
    try {
      const evidence = deps.babysitter;
      if (!evidence) throw unsupported("delivery_records_not_configured");
      const identity = c.get("identity");
      const query: Record<string, string> = {};
      for (const key of new Set(new URL(c.req.url).searchParams.keys())) {
        const all = c.req.queries(key) ?? [];
        if (all.length > 1) return c.json({ error: { code: "invalid_delivery", message: "Repeated delivery filters are unsupported" }, correlationId }, 400);
        query[key] = all[0]!;
      }
      // Neon order: repeated filters (400) above, then the account assertion (403) before any read.
      return c.json(await readBabysitterEvidence(evidence, { orgId: identity.orgId, workspaceId: identity.workspaceId }, query, c.req.header("X-RelayHistory-Expected-Account")));
    } catch (error) {
      if (error instanceof EvidenceRequestError)
        return c.json({ error: { code: error.code, message: error.message, ...(error.reason ? { reason: error.reason } : {}) }, correlationId }, error.status);
      return fail(c, error);
    }
  });

  /**
   * GET /v1/sessions/:id/catalog (self-host only): `workspace=` and `source=` (exactly once)
   * as the timing route, same canary allowlist, same canonical S3 read (selfhost.ts
   * catalogFromCanonical). `catalog` is the session's latest delivered catalog record,
   * `children` its relationship edges, `commitLinks` its delivered commit links; `parents` is
   * always empty (a parent edge lives with the parent session's objects). A session with no
   * pointer is 404 `not_found` (reason `catalog_no_pointers`), the answer relaycontrol maps to
   * an empty catalog; erased is the empty catalog. The 404 is in-workspace only: it is
   * reachable strictly after attestWorkspace and requireCanary pass and the canonical source
   * is wired, so a caller outside the workspace still gets its 401/403/501 and never learns
   * whether a session id exists.
   */
  if (selfhost) {
    app.get("/v1/sessions/:sessionId/catalog", async (c) => {
      try {
        const identity = c.get("identity");
        attestWorkspace(c, identity);
        requireCanary(identity, "catalog");
        const sources = c.req.queries("source") ?? [];
        const source = sources[0]?.trim();
        if (sources.length !== 1 || !source) throw bad("source must be supplied exactly once and be non-empty");
        if (source.length > MAX_ID_CHARS) throw bad("source is not valid");
        const catalog = selfhost.catalog;
        if (!catalog) throw unsupported("catalog_not_configured");
        const sessionId = c.req.param("sessionId");
        if (!sessionId || sessionId.length > MAX_ID_CHARS) throw unsupported("catalog_session_id");
        const scope: CanonicalIdentity = { orgId: identity.orgId, workspaceId: identity.workspaceId, source, sessionId };
        const state = await catalog.state(scope);
        if (state.pointers === 0) {
          log({ route: c.req.routePath, reason: "catalog_no_pointers", status: 404, correlation_id: c.get("correlationId") });
          throw new HttpError(404, "not_found", `No catalog found for session ${sessionId}`, "catalog_no_pointers");
        }
        let payload = EMPTY_CATALOG;
        if (state.live > 0) {
          const controller = new AbortController();
          let timer: ReturnType<typeof setTimeout> | undefined;
          try {
            const snapshot = await Promise.race([
              catalog.source(scope, controller.signal),
              new Promise<never>((_, reject) => {
                timer = setTimeout(() => {
                  reject(new CanonicalReadError("deadline"));
                  controller.abort();
                }, catalog.deadlineMs ?? 3000);
              }),
            ]);
            payload = catalogFromCanonical(scope, snapshot);
          } finally {
            clearTimeout(timer);
          }
        }
        log({
          route: c.req.routePath,
          reason: state.live === 0 ? "catalog_erased" : "catalog_served",
          children: payload.children.length,
          commit_links: payload.commitLinks.length,
          correlation_id: c.get("correlationId"),
        });
        return c.json({ workspaceId: identity.workspaceId, ...payload });
      } catch (error) {
        if (error instanceof CanonicalReadError) return fail(c, unsupported(`catalog_canonical_${error.reason}`, error.details));
        if (error instanceof CatalogInputError) return fail(c, unsupported(`catalog_${error.reason}`));
        return fail(c, error);
      }
    });
  }

  /**
   * GET / POST /v1/sessions/:id/analysis (lane F1): relayhistory's session analysis
   * contract from migration 20261105046000 and the analysis result objects, never Neon.
   * Same canary allowlist. POST additionally needs the `rth:sync` scope (relayhistory's) and the separate
   * admission principal (deps.analysis.admit); without it POST is 501
   * `analysis_admission_not_configured`. A missing or altered result object is a 503.
   */
  const sourceMismatch = () => new HttpError(400, "source_mismatch", "Session source does not match or is ambiguous");
  /**
   * relayhistory routes/session-analysis.ts selectedSource: a session id held by more than
   * one live harness, or a `source` that is not its harness, is 400 source_mismatch.
   */
  const analysisSession = async (c: Context, identity: VerifiedIdentity) => {
    attestWorkspace(c, identity);
    requireCanary(identity, "analysis");
    const analysis = deps.analysis;
    if (!analysis) throw unsupported("analysis_not_configured");
    const sessionId = c.req.param("sessionId");
    if (!sessionId || sessionId.length > MAX_ID_CHARS) throw bad("sessionId is not valid");
    const source = single(c, "source");
    if (source !== undefined && (source.length > 128 || /[\x00-\x1f\x7f]/u.test(source))) throw sourceMismatch();
    const harnesses = [...new Set(await analysis.harnesses(identity, sessionId))];
    if (harnesses.length > 1 || (source && harnesses.length === 1 && harnesses[0] !== source)) throw sourceMismatch();
    return { analysis, sessionId };
  };
  const notFound = (c: Context) =>
    c.json({ error: { code: "not_found", message: "Session not found" }, correlationId: c.get("correlationId") }, 404);

  app.get("/v1/sessions/:sessionId/analysis", async (c) => {
    try {
      const identity = c.get("identity");
      const { analysis, sessionId } = await analysisSession(c, identity);
      const rpc = await analysis.read(identity, sessionId);
      if (rpc.outcome !== "ok" || rpc.sessionId !== sessionId) return notFound(c);
      const body = await assembleAnalyses(rpc, { result: (ref) => analysis.result(ref) });
      return c.json({ ...body, correlationId: c.get("correlationId") });
    } catch (error) {
      if (error instanceof AnalysisReadError || (error as { name?: string })?.name === "AnalysisResultError") {
        log({ route: c.req.routePath, reason: (error as Error).message, status: 503, correlation_id: c.get("correlationId") });
        return c.json({ error: { code: "backend_unavailable", message: "read backend unavailable" }, correlationId: c.get("correlationId") }, 503);
      }
      return fail(c, error);
    }
  });

  app.post("/v1/sessions/:sessionId/analysis", async (c) => {
    try {
      const identity = c.get("identity");
      // relayhistory routes/session-analysis.ts:174-177: POST needs rth:read and rth:sync. Checked
      // (after the workspace attestation, which runs no SQL) before analysisSession's read-role
      // harness query, so an unscoped or cross-workspace POST touches no database.
      attestWorkspace(c, identity);
      if (!identity.scopes.includes("rth:sync"))
        return c.json({ error: { code: "forbidden", message: "missing required scope: rth:sync" }, correlationId: c.get("correlationId") }, 403);
      const { analysis, sessionId } = await analysisSession(c, identity);
      if (!analysis.admit) throw unsupported("analysis_admission_not_configured");
      const out = admitResponse(await analysis.admit(identity, sessionId));
      if (out.retryAfter) c.header("Retry-After", out.retryAfter);
      return c.json({ ...out.body, correlationId: c.get("correlationId") }, out.status);
    } catch (error) {
      return fail(c, error);
    }
  });

  app.notFound((c) => c.json({ error: { code: "unsupported_by_backend", message: "route not served by this backend", reason: "route" }, correlationId: c.get("correlationId") }, 501));

  return app;
}
