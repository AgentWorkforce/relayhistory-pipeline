/**
 * T5 hosted synthetic project-summary fixture: a caller-scoped, bounded feed of
 * project-summary changes and retractions, plus the reference consumer that
 * applies it.
 *
 * Everything here is synthetic and in memory. No production read, credential,
 * network call, deploy, dispatch or activation happens anywhere in this module.
 * The workspace project is `Synthetic/T28`; the cited evidence is PR
 * `Synthetic/T28#17`, one synthetic commit, and session `codex/handoff-session`.
 * Those match the producer's offline evidence (see PRODUCER below): the commit
 * is the one its `stale_pr_handoff` test builds with fixed author, dates and
 * content, linked to the session by an explicit_session CommitLink and matched
 * to the fixture PR head `refs/pull/17/head`.
 *
 * Contract the fixture pins:
 *  - Caller scope: every read names a caller; the host authorises the caller
 *    against the workspace project's current grant and, per row, against the
 *    caller's current access to every source the row came from, at read time.
 *    A cursor is bound to the caller and project it was issued to, and a denial
 *    says nothing about whether the project, row or citation exists.
 *  - Bounds: page limit <= MAX_PAGE_LIMIT, summary text <= MAX_TEXT_CHARS,
 *    citations and edges <= MAX_CITATIONS per item.
 *  - Stable paging and replay: entries carry a caller-scoped position (1..n
 *    over what that caller was delivered), so work a caller cannot see leaves
 *    no gap, count or high-water change for it. Pages are `position > after`
 *    in ascending order; a late update gets a new, higher position and never
 *    shifts an earlier page. Replaying a cursor yields the same positions and
 *    ids; only content the caller can no longer see is replaced by a
 *    content-free tombstone at the same position. Each page returns its own
 *    resume cursor, so a change between pages is never skipped.
 *  - Retraction: a retraction carries ids and a reason only, never text,
 *    citations or edges. Revoking a caller's access to a source after it cached
 *    an upsert gives that caller (and only that caller) a minimal retraction
 *    of the id it already knew, at the highest generation written for the row.
 *    Only callers eligible for the row's full source set are told. Later changes to the
 *    row are absent for it, every later read (including a replay from the
 *    start) yields no content from the revoked source, and a direct citation
 *    lookup refuses exactly as it does for a citation that does not exist. A
 *    caller who never held the source never sees the row's id at all. Losing
 *    the project grant instead denies every read, and the consumer invalidates
 *    its whole cache for that project.
 *  - Generation fence: the consumer keeps the highest generation per summary;
 *    a late, lower-generation upsert is ignored, and a retraction at the
 *    cached generation evicts it.
 *  - Typed edges: `observed` edges stand on cited evidence (assignedBy null);
 *    `assigned` edges name who assigned them (assignedBy set). No edge
 *    is inferred.
 *  - Clocks: eventAt (when it happened at the source), observedAt (when the
 *    pipeline saw it), projectedAt (when this projection was built). They are
 *    reported as given, never reordered or used for precedence.
 *  - Unknown mapping: a summary whose project mapping is unknown carries
 *    projectId null. It never appears in a project's feed and is never assigned
 *    to a project by the consumer.
 *  - Unsupported claims are null: a claim is kept only when a cited reference of
 *    the kind that can support it is present with an observed edge; otherwise the
 *    claim is null, never false or guessed.
 */
import { createHash } from "node:crypto";

export const FIXTURE_SCHEMA = "t5.project-summary-fixture/v1";
export const RECEIPT_SCHEMA = "t5.project-summary-fixture.receipt/v1";
export const MAX_PAGE_LIMIT = 50;
export const DEFAULT_PAGE_LIMIT = 20;
export const MAX_TEXT_CHARS = 280;
export const MAX_CITATIONS = 8;

// ── Synthetic identities (fixed; nothing here is a real tenant) ─────────────
export const SYNTHETIC = {
  orgId: "7e500000-0000-4000-8000-000000000001",
  workspaceId: "7e500000-0000-4000-8000-000000000002",
  otherWorkspaceId: "7e500000-0000-4000-8000-000000000003",
  project: { projectId: "7e500000-0000-4000-8000-0000000000a1", repo: "Synthetic/T28", verified: true },
  callers: {
    member: "7e500000-0000-4000-8000-0000000000c1",
    outsider: "7e500000-0000-4000-8000-0000000000c2",
    revokedLater: "7e500000-0000-4000-8000-0000000000c3",
    /** Caller A: caches the handoff row, then loses row-level access to codex/handoff-session. */
    a: "7e500000-0000-4000-8000-0000000000c4",
    /** Caller B: same project, never held codex/handoff-session. */
    b: "7e500000-0000-4000-8000-0000000000c5",
    /** The handoff's replacement caller (producer actor agent-2, whose predecessor was released). */
    replacement: "7e500000-0000-4000-8000-0000000000c6",
  },
  /** Assignment provenance: its own synthetic receipt, never inferred from a session, branch or commit. */
  assigner: "assignment_receipt/assign-17",
  /** The producer fixture's deterministic synthetic commit (sha1 of fixed inputs), not a real commit. */
  commitSha: "be3754e505bdeec939aa5f53341db6c576f37b1b",
  postRevokeCommitSha: "7e5000000000000000000000000000000000c018",
} as const;

export type Citation =
  | { kind: "pr"; repo: string; number: number; ref: string }
  | { kind: "commit"; repo: string; sha: string; ref: string }
  | { kind: "session"; source: string; sessionId: string; ref: string }
  | { kind: "assignment"; receiptId: string; assignee: string; ref: string }
  /** A stored CommitLink evidence record (the producer's session_commit_links row): the only source of a typed link. */
  | { kind: "commit_link"; source: string; sessionId: string; commitSha: string; matchMethod: string; ref: string };

export interface Edge {
  from: string;
  to: string;
  relation: "session_to_pr" | "session_to_commit" | "commit_to_pr" | "assignment_to_pr";
  basis: "observed" | "assigned";
  assignedBy: string | null;
}

export interface Clocks { eventAt: string; observedAt: string; projectedAt: string }

export type Mapping = { status: "verified"; projectId: string } | { status: "unknown"; projectId: null };

/** Claims a summary may carry. Each is null unless the evidence supports it. */
export interface Claims {
  commitPushed: boolean | null; prOpened: boolean | null; prMerged: boolean | null; ciPassed: boolean | null;
  /** Actor contribution: always unknown (null) while the hosted contribution lookup is unsupported. */
  contribution: null;
}

export interface SummaryContent {
  text: string;
  citations: Citation[];
  edges: Edge[];
  clocks: Clocks;
  claims: Claims;
}

export type FeedEntry =
  | { seq: number; op: "upsert"; summaryId: string; generation: string; mapping: Mapping; sourceRefs: string[]; content: SummaryContent }
  /**
   * Retractions carry a generation per recipient: the highest generation of the
   * row delivered to that recipient (capped at the producer's generation for an
   * explicit retraction). A recipient never learns of a generation it was not
   * delivered. `generation` is the producer-side value and is never shown.
   */
  | { seq: number; op: "retract"; summaryId: string; generation: string; generations: Record<string, string>; mapping: Mapping; reason: "superseded" | "withdrawn" }
  | { seq: number; op: "access_revoked"; summaryId: string; generation: string; generations: Record<string, string>; mapping: Mapping; ref: string; reason: "access_revoked" | "source_revoked" };

/**
 * What a caller sees: upserts with content, retractions, or tombstones (content
 * withheld at read time). `position` is caller-scoped: 1..n over what this
 * caller was delivered for this project, never the global log sequence.
 */
export type PageEntry =
  | { position: number; op: "upsert"; summaryId: string; generation: string; projectId: string; content: SummaryContent }
  | { position: number; op: "retract"; summaryId: string; generation: string; projectId: string; reason: string }
  | { position: number; op: "tombstone"; summaryId: string; generation: string; projectId: string };

/** `highWater` is this caller's own delivered count; `resumeCursor` resumes after this page's last entry. */
export interface Page { entries: PageEntry[]; nextCursor: string | null; resumeCursor: string; highWater: number; limit: number }
export type ReadResult = { ok: true; page: Page } | { ok: false; error: "not_found_or_forbidden" | "invalid_cursor" | "invalid_request" };

export const pr17: Citation = { kind: "pr", repo: SYNTHETIC.project.repo, number: 17, ref: "Synthetic/T28#17" };
export const commit17: Citation = { kind: "commit", repo: SYNTHETIC.project.repo, sha: SYNTHETIC.commitSha, ref: `Synthetic/T28@${SYNTHETIC.commitSha}` };
export const handoffSession: Citation = { kind: "session", source: "codex", sessionId: "handoff-session", ref: "codex/handoff-session" };
/** The producer's pinned synthetic CommitLink row, stored as evidence. The follow-up commit has no such record. */
export const commitLink17: Extract<Citation, { kind: "commit_link" }> = { kind: "commit_link", source: "codex", sessionId: "handoff-session",
  commitSha: SYNTHETIC.commitSha, matchMethod: "explicit_session", ref: `CommitLink/codex/handoff-session@${SYNTHETIC.commitSha}` };
export const assignment17: Citation = { kind: "assignment", receiptId: "assign-17", assignee: "agent-3", ref: SYNTHETIC.assigner };
export const unmappedSession: Citation = { kind: "session", source: "codex", sessionId: "unmapped-session", ref: "codex/unmapped-session" };

export class FixtureContractError extends Error {
  readonly code = "project_summary_fixture_invalid";
  constructor(readonly reason: string) { super(`project summary fixture contract refused: ${reason}`); }
}
const refuse = (reason: string): never => { throw new FixtureContractError(reason); };
const sha256 = (s: string) => createHash("sha256").update(s).digest("hex");
const iso = (v: string) => /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3})?Z$/.test(v) && !Number.isNaN(Date.parse(v));
const generation = (v: string) => /^[1-9][0-9]{0,18}$/.test(v) && BigInt(v) <= 9223372036854775807n;

/** Claims the cited, observed evidence can support. Everything else is null. */
export function supportedClaims(proposed: Partial<Record<keyof Claims, boolean>>, citations: Citation[], edges: Edge[]): Claims {
  const observedTo = new Set(edges.filter(e => e.basis === "observed").flatMap(e => [e.from, e.to]));
  const has = (kind: Citation["kind"]) => citations.some(c => c.kind === kind && observedTo.has(c.ref));
  const keep = (k: keyof Claims, ok: boolean) => (ok && typeof proposed[k] === "boolean" ? proposed[k]! : null);
  return {
    commitPushed: keep("commitPushed", has("commit")),
    prOpened: keep("prOpened", has("pr")),
    // Merge state and CI results need evidence this fixture never carries (a merge or check-run record).
    prMerged: null,
    ciPassed: null,
    contribution: null,
  };
}

/** Validate a summary's content against the bounds and edge typing. */
export function assertContent(c: SummaryContent): void {
  if (typeof c.text !== "string" || c.text.length === 0 || c.text.length > MAX_TEXT_CHARS) refuse("text_bounds");
  if (c.citations.length === 0 || c.citations.length > MAX_CITATIONS) refuse("citation_bounds");
  if (c.edges.length > MAX_CITATIONS) refuse("edge_bounds");
  const refs = new Set(c.citations.map(x => x.ref));
  if (refs.size !== c.citations.length) refuse("duplicate_citation");
  for (const l of c.citations) {
    if (l.kind !== "commit_link") continue;
    const ok = c.citations.some(s => s.kind === "session" && s.source === l.source && s.sessionId === l.sessionId) &&
      c.citations.some(s => s.kind === "commit" && s.sha === l.commitSha);
    if (!ok || typeof l.matchMethod !== "string" || l.matchMethod.length === 0) refuse("commit_link_uncited");
  }
  for (const e of c.edges) {
    if (!refs.has(e.from) || !refs.has(e.to)) refuse("edge_uncited");
    if (e.basis === "observed" && e.assignedBy !== null) refuse("observed_edge_assigned_by");
    if (e.basis === "assigned" && (typeof e.assignedBy !== "string" || e.assignedBy.length === 0)) refuse("assigned_edge_without_assigner");
    if (e.basis !== "observed" && e.basis !== "assigned") refuse("edge_basis");
  }
  if (!iso(c.clocks.eventAt) || !iso(c.clocks.observedAt) || !iso(c.clocks.projectedAt)) refuse("clock_format");
  if (Date.parse(c.clocks.observedAt) < Date.parse(c.clocks.eventAt)) refuse("observed_before_event");
  if (Date.parse(c.clocks.projectedAt) < Date.parse(c.clocks.observedAt)) refuse("projected_before_observed");
  if (c.claims.contribution !== null) refuse("unsupported_claim:contribution");
  const expected = supportedClaims(c.claims as unknown as Partial<Record<keyof Claims, boolean>>, c.citations, c.edges);
  for (const k of Object.keys(expected) as (keyof Claims)[]) if (c.claims[k] !== null && expected[k] === null) refuse(`unsupported_claim:${k}`);
}


// ── The hosted synthetic feed ──────────────────────────────────────────────
interface Grant { callerId: string; workspaceId: string; projectId: string }

/**
 * Bind a cursor to caller, project and position. The digest is an integrity
 * check against accidental reuse; a real host must MAC it. Authorisation never
 * depends on the cursor: every read re-checks the caller's current grant.
 */
function cursorFor(callerId: string, projectId: string, after: number): string {
  const bind = sha256(`${FIXTURE_SCHEMA}\n${callerId}\n${projectId}\n${after}`).slice(0, 32);
  return Buffer.from(JSON.stringify({ v: 1, after, bind })).toString("base64url");
}
function parseCursor(cursor: string, callerId: string, projectId: string): number | null {
  try {
    const v = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8")) as { v?: unknown; after?: unknown; bind?: unknown };
    if (v.v !== 1 || !Number.isSafeInteger(v.after) || (v.after as number) < 0) return null;
    return cursorFor(callerId, projectId, v.after as number) === cursor ? (v.after as number) : null;
  } catch { return null; }
}

export type CommitLinkLookup =
  | { ok: true; relation: "CommitLink"; summaryId: string; edge: Edge; evidence: string; commitLink: { source: string; sessionId: string; commitSha: string; matchMethod: string } }
  | { ok: false; error: "not_found_or_forbidden" };
export type CitationLookup = { ok: true; citation: Citation; summaryIds: string[] } | { ok: false; error: "not_found_or_forbidden" };
type Upsert = Extract<FeedEntry, { op: "upsert" }>;

/**
 * Visibility is decided per caller and recorded as that caller's own delivery
 * list for each project, so positions are caller-scoped: a caller's positions
 * are 1..n over exactly what it was delivered, and work it cannot see leaves no
 * gap, count or high-water change in anything it reads.
 *  - upsert: delivered to each caller that holds every source the row came
 *    from when it is written. On read it shows content while the caller still
 *    holds them all and no retraction at or above its generation exists;
 *    otherwise a content-free tombstone at the same position.
 *  - access_revoked: delivered only to the revoked callers that were eligible
 *    for the row's full source set, at the highest generation ever written for
 *    the row, so it evicts whatever generation the caller cached.
 *  - retract: delivered only to callers that were delivered the row before.
 * A caller granted a source later is delivered the newest generation of each
 * row it is now eligible for and has never been delivered, at new positions.
 * Out of scope: re-granting a source after revocation does not redeliver rows
 * the caller was already delivered; it needs a host-side fresh snapshot
 * (stale, never a leak).
 */
export class SyntheticProjectSummaryFeed {
  private readonly log: FeedEntry[] = [];
  private readonly grants: Grant[] = [];
  private readonly held = new Set<string>();
  /** `${callerId}\n${projectId}` → the log seqs delivered to that caller for that project, in delivery order. */
  private readonly delivered = new Map<string, number[]>();
  private readonly callers = new Set<string>();

  grant(callerId: string, workspaceId: string, projectId: string): void { this.grants.push({ callerId, workspaceId, projectId }); this.callers.add(callerId); }
  /** Revoke a caller's project grant: every read for it is denied from now on. */
  revokeCaller(callerId: string, projectId: string): void {
    for (let i = this.grants.length - 1; i >= 0; i--) if (this.grants[i]!.callerId === callerId && this.grants[i]!.projectId === projectId) this.grants.splice(i, 1);
  }
  grantSource(callerId: string, ref: string): void {
    this.callers.add(callerId);
    if (this.held.has(`${callerId}\n${ref}`)) return;
    this.held.add(`${callerId}\n${ref}`);
    // Late grant: deliver the newest generation of each row now eligible and never delivered.
    for (const u of this.newestUpserts()) {
      if (u.mapping.status !== "verified" || !u.sourceRefs.includes(ref) || !this.eligible(callerId, u)) continue;
      if (!this.list(callerId, u.mapping.projectId).some(s => this.log[s - 1]!.summaryId === u.summaryId)) this.deliver(callerId, u);
    }
  }

  private holds(callerId: string, ref: string): boolean { return this.held.has(`${callerId}\n${ref}`); }
  private eligible(callerId: string, u: Upsert): boolean { return u.sourceRefs.every(r => this.holds(callerId, r)); }
  private list(callerId: string, projectId: string): number[] {
    const k = `${callerId}\n${projectId}`;
    let l = this.delivered.get(k);
    if (!l) { l = []; this.delivered.set(k, l); }
    return l;
  }
  private deliver(callerId: string, e: FeedEntry): void { if (e.mapping.status === "verified") this.list(callerId, e.mapping.projectId).push(e.seq); }
  private wasDelivered(callerId: string, e: FeedEntry): boolean {
    return e.mapping.status === "verified" && this.list(callerId, e.mapping.projectId).some(s => this.log[s - 1]!.summaryId === e.summaryId);
  }
  /** Highest generation per summary (not last arrival). */
  private newestUpserts(): Upsert[] {
    const best = new Map<string, Upsert>();
    for (const e of this.log) if (e.op === "upsert") { const b = best.get(e.summaryId); if (!b || BigInt(e.generation) > BigInt(b.generation)) best.set(e.summaryId, e); }
    return [...best.values()];
  }
  /** Highest generation of a row delivered to this caller as an upsert (0n if none). */
  private deliveredMax(callerId: string, projectId: string, summaryId: string): bigint {
    return this.list(callerId, projectId).map(s => this.log[s - 1]!)
      .reduce((m, e) => (e.op === "upsert" && e.summaryId === summaryId && BigInt(e.generation) > m ? BigInt(e.generation) : m), 0n);
  }

  upsert(e: { summaryId: string; generation: string; mapping: Mapping; sourceRefs: string[]; content: SummaryContent }): number {
    if (!generation(e.generation)) refuse("generation");
    if (e.sourceRefs.length === 0) refuse("source_refs");
    assertContent(e.content);
    const entry: Upsert = { seq: this.log.length + 1, op: "upsert", ...structuredClone(e) };
    this.log.push(entry);
    for (const c of this.callers) if (this.eligible(c, entry)) this.deliver(c, entry);
    return entry.seq;
  }
  retract(e: { summaryId: string; generation: string; mapping: Mapping; reason: "superseded" | "withdrawn" }): number {
    if (!generation(e.generation)) refuse("generation");
    const probe = { ...e, seq: 0, op: "retract" as const, generations: {} };
    const to = [...this.callers].filter(c => this.wasDelivered(c, probe));
    const generations: Record<string, string> = {};
    for (const c of to) {
      const seen = this.deliveredMax(c, (e.mapping as { projectId: string }).projectId, e.summaryId);
      generations[c] = (BigInt(e.generation) < seen ? BigInt(e.generation) : seen).toString();
    }
    const entry: FeedEntry = { seq: this.log.length + 1, op: "retract", ...e, generations };
    this.log.push(entry);
    for (const c of to) this.deliver(c, entry);
    return entry.seq;
  }

  private revoke(callerIds: string[], ref: string, reason: "access_revoked" | "source_revoked"): number[] {
    const affected = callerIds.filter(c => this.holds(c, ref));
    const seqs: number[] = [];
    const rows = new Map<string, Upsert[]>();
    for (const e of this.log) if (e.op === "upsert" && e.sourceRefs.includes(ref)) rows.set(e.summaryId, [...(rows.get(e.summaryId) ?? []), e]);
    for (const [summaryId, ups] of rows) {
      // Only callers eligible for a version's full source set, and delivered the row, are told it is gone.
      const to = affected.filter(c => ups.some(u => this.eligible(c, u)) && this.wasDelivered(c, ups[0]!));
      if (to.length === 0) continue;
      const mapping = ups[ups.length - 1]!.mapping;
      // Fence each recipient at the highest generation it was delivered, never at one it could not see.
      const generations: Record<string, string> = {};
      for (const c of to) generations[c] = this.deliveredMax(c, (mapping as { projectId: string }).projectId, summaryId).toString();
      const top = ups.reduce((m, u) => (BigInt(u.generation) > m ? BigInt(u.generation) : m), 0n).toString();
      const entry: FeedEntry = { seq: this.log.length + 1, op: "access_revoked", summaryId, generation: top, generations, mapping, ref, reason };
      this.log.push(entry);
      for (const c of to) this.deliver(c, entry);
      seqs.push(entry.seq);
    }
    for (const c of affected) this.held.delete(`${c}\n${ref}`);
    return seqs;
  }
  /** Revoke one caller's access to one source (row-level), keeping its project grant. */
  revokeAccess(callerId: string, ref: string): number[] { return this.revoke([callerId], ref, "access_revoked"); }
  /** Revoke a source for every caller (e.g. a session's sharing is withdrawn). */
  revokeSource(ref: string): number[] { return this.revoke([...this.callers], ref, "source_revoked"); }

  private authorised(callerId: string, projectId: string): boolean {
    return this.grants.some(g => g.callerId === callerId && g.projectId === projectId && g.workspaceId === SYNTHETIC.workspaceId);
  }

  private view(callerId: string, e: FeedEntry, position: number, projectId: string): PageEntry {
    if (e.op !== "upsert") {
      return { position, summaryId: e.summaryId, generation: e.generations[callerId]!, projectId, op: "retract", reason: e.reason };
    }
    const base = { position, summaryId: e.summaryId, generation: e.generation, projectId };
    const withdrawn = this.log.some(x => x.seq > e.seq && x.summaryId === e.summaryId && x.op === "retract" && BigInt(x.generation) >= BigInt(e.generation));
    return this.eligible(callerId, e) && !withdrawn ? { ...base, op: "upsert", content: structuredClone(e.content) } : { ...base, op: "tombstone" };
  }
  private visibleTo(callerId: string, projectId: string): PageEntry[] {
    return this.list(callerId, projectId).map((s, i) => this.view(callerId, this.log[s - 1]!, i + 1, projectId));
  }

  /**
   * Caller-scoped page of one verified workspace project's summaries. Every
   * page carries `resumeCursor`, the position after its last entry, computed in
   * the same read: a consumer that resumes from it never skips a later change.
   */
  read(req: { callerId: string; projectId: string; cursor?: string | null; limit?: number }): ReadResult {
    if (typeof req.callerId !== "string" || typeof req.projectId !== "string") return { ok: false, error: "invalid_request" };
    const limit = req.limit ?? DEFAULT_PAGE_LIMIT;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_PAGE_LIMIT) return { ok: false, error: "invalid_request" };
    // Authorise before looking at the cursor or the log, so a denial carries no existence signal.
    if (!this.authorised(req.callerId, req.projectId)) return { ok: false, error: "not_found_or_forbidden" };
    const after = req.cursor == null ? 0 : parseCursor(req.cursor, req.callerId, req.projectId);
    if (after === null) return { ok: false, error: "invalid_cursor" };
    const mine = this.visibleTo(req.callerId, req.projectId);
    if (after > mine.length) return { ok: false, error: "invalid_cursor" };
    const entries = mine.slice(after, after + limit);
    const last = after + entries.length;
    const resumeCursor = cursorFor(req.callerId, req.projectId, last);
    return { ok: true, page: { entries, nextCursor: last < mine.length ? resumeCursor : null, resumeCursor, highWater: mine.length, limit } };
  }

  /**
   * Direct citation lookup. Answers only for a citation the caller can see in a
   * summary whose newest delivered state is visible content; every refusal is
   * identical, whether the citation is revoked, never visible, or does not exist.
   */
  lookupCitation(callerId: string, projectId: string, ref: string): CitationLookup {
    const refused = { ok: false as const, error: "not_found_or_forbidden" as const };
    if (!this.authorised(callerId, projectId)) return refused;
    let citation: Citation | undefined;
    const summaryIds: string[] = [];
    for (const e of this.liveView(callerId, projectId)) {
      const c = e.content.citations.find(x => x.ref === ref);
      if (c) { citation ??= c; summaryIds.push(e.summaryId); }
    }
    return citation ? { ok: true, citation: structuredClone(citation), summaryIds: summaryIds.sort() } : refused;
  }

  /**
   * Typed CommitLink lookup. Answers only when a summary whose newest delivered
   * state is visible content to this caller carries both the observed
   * session_to_commit edge and a stored commit_link evidence record matching the
   * session and commit exactly; the method returned is the stored one, never
   * constructed. An observed edge without a stored record, or a commit seen only
   * through another summary, leaves the link unavailable, refused identically
   * to an absent link.
   */
  lookupCommitLink(callerId: string, projectId: string, sessionRef: string, commitRef: string): CommitLinkLookup {
    const refused = { ok: false as const, error: "not_found_or_forbidden" as const };
    if (!this.authorised(callerId, projectId)) return refused;
    for (const e of this.liveView(callerId, projectId)) {
      const edge = e.content.edges.find(x => x.relation === "session_to_commit" && x.basis === "observed" && x.from === sessionRef && x.to === commitRef);
      const session = e.content.citations.find(c => c.ref === sessionRef);
      const commit = e.content.citations.find(c => c.ref === commitRef);
      if (!edge || session?.kind !== "session" || commit?.kind !== "commit") continue;
      const record = e.content.citations.find((c): c is Extract<Citation, { kind: "commit_link" }> => c.kind === "commit_link" &&
        c.source === session.source && c.sessionId === session.sessionId && c.commitSha === commit.sha);
      if (record) {
        return { ok: true, relation: "CommitLink", summaryId: e.summaryId, edge: structuredClone(edge), evidence: record.ref,
          commitLink: { source: record.source, sessionId: record.sessionId, commitSha: record.commitSha, matchMethod: record.matchMethod } };
      }
    }
    return refused;
  }

  /** The caller's generation-fenced live upserts (what the reference consumer would hold). */
  private liveView(callerId: string, projectId: string): Extract<PageEntry, { op: "upsert" }>[] {
    const live = new Map<string, PageEntry>();
    for (const e of this.visibleTo(callerId, projectId)) {
      const cur = live.get(e.summaryId);
      if (!cur || (e.op === "upsert" ? BigInt(e.generation) > BigInt(cur.generation) : BigInt(e.generation) >= BigInt(cur.generation))) live.set(e.summaryId, e);
    }
    return [...live.values()].filter((e): e is Extract<PageEntry, { op: "upsert" }> => e.op === "upsert").sort((x, y) => (x.summaryId < y.summaryId ? -1 : 1));
  }

  /** Summaries whose project mapping is unknown: ids only, never content, never a project, and only from held sources. */
  unmapped(callerId: string): { ok: false; error: "not_found_or_forbidden" } | { ok: true; summaryIds: string[] } {
    if (!this.grants.some(g => g.callerId === callerId && g.workspaceId === SYNTHETIC.workspaceId)) return { ok: false, error: "not_found_or_forbidden" };
    return { ok: true, summaryIds: [...new Set(this.newestUpserts().filter(e => e.mapping.status === "unknown" && this.eligible(callerId, e)).map(e => e.summaryId))] };
  }

  digest(): string { return sha256(JSON.stringify(this.log)); }
}

// ── Reference consumer ─────────────────────────────────────────────────────
export interface ConsumerState {
  callerId: string;
  projectId: string;
  cursor: string | null;
  summaries: Map<string, { generation: bigint; content: SummaryContent | null }>;
  ignoredStale: number;
}
export const newConsumer = (callerId: string, projectId: string): ConsumerState =>
  ({ callerId, projectId, cursor: null, summaries: new Map(), ignoredStale: 0 });

/**
 * Apply one page. An upsert wins only at a strictly higher generation; a
 * retraction or tombstone evicts at its own generation or higher, so an
 * access retraction at the cached generation evicts, and nothing at or below it
 * can bring content back.
 */
export function applyPage(state: ConsumerState, page: Page): void {
  for (const e of page.entries) {
    if (e.projectId !== state.projectId) refuse("foreign_project_entry");
    const g = BigInt(e.generation);
    const cur = state.summaries.get(e.summaryId);
    if (e.op === "upsert") {
      if (cur && cur.generation >= g) { state.ignoredStale++; continue; }
      state.summaries.set(e.summaryId, { generation: g, content: structuredClone(e.content) });
      continue;
    }
    if (cur && cur.generation > g) { state.ignoredStale++; continue; }
    state.summaries.set(e.summaryId, { generation: g, content: null });
  }
}

/** Drain the feed from the consumer's cursor. On denial, invalidate every cached summary for the project. */
export function consume(feed: SyntheticProjectSummaryFeed, state: ConsumerState, limit = DEFAULT_PAGE_LIMIT): { ok: true; pages: number } | { ok: false; error: string } {
  let pages = 0;
  for (;;) {
    const r = feed.read({ callerId: state.callerId, projectId: state.projectId, cursor: state.cursor, limit });
    if (!r.ok) {
      if (r.error === "not_found_or_forbidden") state.summaries.clear();
      return { ok: false, error: r.error };
    }
    applyPage(state, r.page);
    pages++;
    // Resume from the cursor returned with this very page, never from a second read.
    state.cursor = r.page.resumeCursor;
    if (r.page.nextCursor === null) return { ok: true, pages };
  }
}

/** Visible content the consumer holds, in summaryId order (for assertions and the receipt). */
export function visible(state: ConsumerState): { summaryId: string; generation: string; content: SummaryContent }[] {
  return [...state.summaries.entries()].filter(([, v]) => v.content !== null).sort(([a], [b]) => (a < b ? -1 : 1))
    .map(([summaryId, v]) => ({ summaryId, generation: v.generation.toString(), content: v.content! }));
}

// ── The fixture scenario ───────────────────────────────────────────────────
export const SUMMARY = {
  handoff: "7e500000-0000-4000-8000-0000000000e1",
  pr: "7e500000-0000-4000-8000-0000000000e2",
  unmapped: "7e500000-0000-4000-8000-0000000000e3",
  filler: (i: number) => `7e500000-0000-4000-8000-0000000001${i.toString(16).padStart(2, "0")}`,
} as const;
const verified: Mapping = { status: "verified", projectId: SYNTHETIC.project.projectId };
const edges = {
  sessionToCommit: { from: handoffSession.ref, to: commit17.ref, relation: "session_to_commit", basis: "observed", assignedBy: null } as Edge,
  commitToPr: { from: commit17.ref, to: pr17.ref, relation: "commit_to_pr", basis: "observed", assignedBy: null } as Edge,
  assignmentToPr: { from: assignment17.ref, to: pr17.ref, relation: "assignment_to_pr", basis: "assigned", assignedBy: SYNTHETIC.assigner } as Edge,
};
/** The producer fixture's commit time: the handoff session's action happened here. */
const T0 = Date.parse("2026-09-19T10:00:00.000Z");
const at = (min: number) => new Date(T0 + min * 60_000).toISOString();
const content = (text: string, citations: Citation[], es: Edge[], clocks: Clocks, proposed: Partial<Record<keyof Claims, boolean>>): SummaryContent =>
  ({ text, citations, edges: es, clocks, claims: supportedClaims(proposed, citations, es) });

/** Written only after caller A's access to codex/handoff-session is revoked; A and B must never see any of it. */
export const POST_REVOKE = {
  text: "POSTREVOKE handoff session pushed a follow-up commit to T28#17.",
  commit: { kind: "commit", repo: SYNTHETIC.project.repo, sha: SYNTHETIC.postRevokeCommitSha, ref: `Synthetic/T28@${SYNTHETIC.postRevokeCommitSha}` } as Citation,
} as const;

/**
 * Phase 1: grants, initial upserts and filler (enough for several pages).
 * Callers: member and A hold every source; B holds the project and PR #17 but
 * never codex/handoff-session; revokedLater loses its project grant in phase 3.
 */
export function buildPhase1(feed: SyntheticProjectSummaryFeed): { cachedUpsertSeq: number } {
  const { member, a, b, revokedLater, outsider } = SYNTHETIC.callers;
  const { replacement } = SYNTHETIC.callers;
  for (const c of [member, a, b, revokedLater, replacement]) feed.grant(c, SYNTHETIC.workspaceId, SYNTHETIC.project.projectId);
  // The outsider holds a grant in a different workspace only.
  feed.grant(outsider, SYNTHETIC.otherWorkspaceId, SYNTHETIC.project.projectId);
  for (const c of [member, a, revokedLater, replacement]) for (const s of [handoffSession, pr17, unmappedSession]) feed.grantSource(c, s.ref);
  feed.grantSource(b, pr17.ref);
  const cachedUpsertSeq = feed.upsert({ summaryId: SUMMARY.handoff, generation: "1", mapping: verified, sourceRefs: [handoffSession.ref],
    content: content("Handoff session pushed a commit for T28#17; the PR has a separate synthetic assignment.",
      [handoffSession, commit17, commitLink17, pr17, assignment17], [edges.sessionToCommit, edges.commitToPr, edges.assignmentToPr],
      { eventAt: at(0), observedAt: at(2), projectedAt: at(3) },
      // prMerged/ciPassed are proposed but unsupported: the fixture must null them.
      { commitPushed: true, prOpened: true, prMerged: true, ciPassed: true }) });
  feed.upsert({ summaryId: SUMMARY.pr, generation: "1", mapping: verified, sourceRefs: [pr17.ref],
    content: content("T28#17 is open with one synthetic commit.", [pr17, commit17], [edges.commitToPr],
      { eventAt: at(1), observedAt: at(4), projectedAt: at(5) }, { prOpened: true, prMerged: false }) });
  feed.upsert({ summaryId: SUMMARY.unmapped, generation: "1", mapping: { status: "unknown", projectId: null }, sourceRefs: [unmappedSession.ref],
    content: content("Session with no verified project mapping.", [unmappedSession], [],
      { eventAt: at(1), observedAt: at(5), projectedAt: at(6) }, { commitPushed: true }) });
  for (let i = 0; i < 5; i++) {
    feed.upsert({ summaryId: SUMMARY.filler(i), generation: "1", mapping: verified, sourceRefs: [pr17.ref],
      content: content(`Synthetic filler summary ${i} for paging.`, [pr17], [],
        { eventAt: at(10 + i), observedAt: at(11 + i), projectedAt: at(12 + i) }, {}) });
  }
  return { cachedUpsertSeq };
}

export interface Phase2Marks { lateUpdateSeq: number; staleSeq: number; revokeASeqs: number[]; postRevokeSeq: number }
/** Phase 2: late update, a late stale generation, revoke A's access to the handoff session, then change that row. */
export function buildPhase2(feed: SyntheticProjectSummaryFeed): Phase2Marks {
  // Late update: generation 3 of the PR summary arrives; its event happened before the filler's.
  const lateUpdateSeq = feed.upsert({ summaryId: SUMMARY.pr, generation: "3", mapping: verified, sourceRefs: [pr17.ref],
    content: content("T28#17 gained review activity (late-arriving update).", [pr17, commit17], [edges.commitToPr],
      { eventAt: at(6), observedAt: at(30), projectedAt: at(31) }, { prOpened: true }) });
  // A stale generation 2 delivered after generation 3: the consumer must ignore it.
  const staleSeq = feed.upsert({ summaryId: SUMMARY.pr, generation: "2", mapping: verified, sourceRefs: [pr17.ref],
    content: content("Stale generation that must not win.", [pr17], [],
      { eventAt: at(5), observedAt: at(32), projectedAt: at(33) }, {}) });
  const revokeASeqs = feed.revokeAccess(SYNTHETIC.callers.a, handoffSession.ref);
  // The now-inaccessible row changes: new text and a new commit citation.
  const postRevokeSeq = feed.upsert({ summaryId: SUMMARY.handoff, generation: "2", mapping: verified, sourceRefs: [handoffSession.ref],
    // The follow-up keeps the original CommitLink and adds a second observed commit.
    // c018 gets an observed edge but no stored CommitLink record: its typed link must stay unavailable.
    content: content(POST_REVOKE.text, [handoffSession, commit17, commitLink17, POST_REVOKE.commit, pr17, assignment17],
      [edges.sessionToCommit, edges.commitToPr, { ...edges.sessionToCommit, to: POST_REVOKE.commit.ref }, { ...edges.commitToPr, from: POST_REVOKE.commit.ref }, edges.assignmentToPr],
      { eventAt: at(34), observedAt: at(35), projectedAt: at(36) }, { commitPushed: true }) });
  return { lateUpdateSeq, staleSeq, revokeASeqs, postRevokeSeq };
}

/** Phase 3: the handoff session's sharing is withdrawn for everyone; revokedLater loses its project grant. */
export function buildPhase3(feed: SyntheticProjectSummaryFeed): { revokeSourceSeqs: number[] } {
  const revokeSourceSeqs = feed.revokeSource(handoffSession.ref);
  feed.revokeCaller(SYNTHETIC.callers.revokedLater, SYNTHETIC.project.projectId);
  return { revokeSourceSeqs };
}

// ── Producer attribution cross-check ───────────────────────────────────────
/** The producer evidence this fixture mirrors. Pinned for comparison only; nothing here runs or reads it. */
export const PRODUCER = {
  repo: "AgentWorkforce/relayhistory",
  commit: "a02c0f9390f7eb878faac4c2604e3ae90d73589c",
  fixture: "examples/fixtures/t30_attribution.py",
  test: "crates/ai-hist/tests/t28_project_evidence.rs::stale_pr_handoff",
} as const;

/**
 * Attribution, each fact with its own citation and provenance. Membership,
 * registration, action and assignment are separate records; none is derived
 * from another, and the branch is a search hint only. Contribution stays
 * unknown because the hosted contribution lookup is unsupported.
 */
export function attributionRecord() {
  const observedAt = new Date(T0).toISOString();
  /** The producer's synthetic launch context: reader, org, workspace, source, session. */
  const ctx = ["test-reader", "org-A", "workspace-A", "codex", "handoff-session"];
  return {
    synthetic: true as const,
    producer: PRODUCER,
    /** The exact four CommitLink fields (session_commit_links source, session_id, commit_sha, match_method). */
    commitLink: { source: commitLink17.source, sessionId: commitLink17.sessionId, commitSha: commitLink17.commitSha, matchMethod: commitLink17.matchMethod },
    commitLinkEvidence: commitLink17.ref,
    producerCitation: ["CommitLink", "codex", "handoff-session", SYNTHETIC.commitSha, "explicit_session"] as const,
    prMembership: { citation: pr17.ref, provenance: "fixture_pr_head", headRef: "refs/pull/17/head", observedHead: SYNTHETIC.commitSha,
      observedAt, membership: "matches fixture PR head" },
    actorRegistration: { citation: "synthetic_launch_receipt", context: ctx, actor: "agent-1" },
    action: { citation: commit17.ref, kind: "commit", actor: "agent-1", status: "succeeded", at: observedAt },
    assignment: { citation: assignment17.ref, provenance: "assignment_receipt", receiptId: "assign-17", target: pr17.ref, assignee: "agent-3" },
    branchHint: { branch: "fixture/work", use: "search_context_only" },
    contribution: null,
    contributionStatus: "unknown_hosted_lookup_unsupported" as const,
    sdk: { assignedOwner: null, relayActor: null, resumeVerified: false, livePresenceChecked: false },
  };
}

// ── Receipt ────────────────────────────────────────────────────────────────
export interface ReceiptCheck { id: string; pass: boolean; detail: string }
/** A's and B's synthetic responses and cache states around A's row-level revocation. */
export interface RevocationProbe {
  aCacheBefore: { summaryId: string; generation: string; text: string | null }[];
  aOldCursorPoll: ReadResult;
  aCacheAfter: { summaryId: string; generation: string; text: string | null }[];
  aFreshSnapshot: ReadResult;
  aLookupSession: CitationLookup;
  aLookupPostRevokeCommit: CitationLookup;
  bSnapshot: ReadResult;
  bLookupSession: CitationLookup;
  bLookupPostRevokeCommit: CitationLookup;
  memberSeesChange: boolean;
}
export interface Receipt {
  schema: typeof RECEIPT_SCHEMA;
  fixture: typeof FIXTURE_SCHEMA;
  synthetic: true;
  productionReads: false;
  credentialsUsed: false;
  network: false;
  deployOrActivation: false;
  project: { projectId: string; repo: string; verified: true };
  citations: string[];
  feedDigest: string;
  consumer: { invocation: string; callerId: string; pages: number; ignoredStale: number; finalVisible: { summaryId: string; generation: string }[]; stateDigest: string };
  revocationProbe: RevocationProbe;
  attribution: ReturnType<typeof attributionRecord>;
  handoff: {
    replacementCaller: string;
    resolvedSession: CitationLookup;
    resolvedCommitLink: CommitLinkLookup;
    resolvedCommitCitation: CitationLookup;
    /** B sees the commit through the PR summary but not the session's CommitLink. */
    commitVisibleLinkUnavailable: { commit: CitationLookup; link: CommitLinkLookup; absentLink: CommitLinkLookup };
    /** The follow-up commit: an authorised caller sees its observed edge, but with no stored record the typed link is unavailable. */
    edgeWithoutRecord: { commit: CitationLookup; link: CommitLinkLookup };
    unauthorizedPresent: CitationLookup;
    unauthorizedAbsent: CitationLookup;
    outsiderPresent: CitationLookup;
  };
  checks: ReceiptCheck[];
  pass: boolean;
}
export const CONSUMER_INVOCATION = "bun run src/canonical-project-events/project-summary-fixture-cli.ts";

const cacheView = (s: ConsumerState) => [...s.summaries.entries()].sort(([x], [y]) => (x < y ? -1 : 1))
  .map(([summaryId, v]) => ({ summaryId, generation: v.generation.toString(), text: v.content?.text ?? null }));
/** Strings that must never reach a caller who lost (or never had) the handoff session. */
const HANDOFF_SECRETS = [POST_REVOKE.text, "POSTREVOKE", SYNTHETIC.postRevokeCommitSha, handoffSession.ref, "Handoff session pushed"];
export const leaks = (v: unknown, needles: readonly string[] = HANDOFF_SECRETS) => { const s = JSON.stringify(v); return needles.filter(n => s.includes(n)); };

/** Run the whole scenario and return the machine-readable receipt. Deterministic. */
export function runFixture(): Receipt {
  const checks: ReceiptCheck[] = [];
  const check = (id: string, pass: boolean, detail: string) => { checks.push({ id, pass, detail }); };
  const feed = new SyntheticProjectSummaryFeed();
  const { cachedUpsertSeq } = buildPhase1(feed);
  const pid = SYNTHETIC.project.projectId;
  const { a, b } = SYNTHETIC.callers;

  const member = newConsumer(SYNTHETIC.callers.member, pid);
  const first = consume(feed, member, 3);
  const cached = member.summaries.get(SUMMARY.handoff)?.content ?? null;
  check("cached_upsert", first.ok && cached !== null, `handoff summary cached at seq ${cachedUpsertSeq}`);
  check("bounded_paging", first.ok && first.pages >= 3, `limit 3 drained in ${first.ok ? first.pages : 0} pages`);
  check("unsupported_claims_null", cached !== null && cached.claims.prMerged === null && cached.claims.ciPassed === null && cached.claims.commitPushed === true,
    "prMerged and ciPassed proposed true without evidence; both null");
  check("typed_edges", cached !== null && cached.edges.some(e => e.basis === "observed" && e.assignedBy === null) &&
    cached.edges.some(e => e.basis === "assigned" && e.assignedBy === SYNTHETIC.assigner), "observed and assigned edges distinct");
  check("clocks", cached !== null && cached.clocks.eventAt < cached.clocks.observedAt && cached.clocks.observedAt < cached.clocks.projectedAt,
    "eventAt < observedAt < projectedAt carried as given");
  check("unknown_mapping_excluded", !member.summaries.has(SUMMARY.unmapped), "unknown-mapping summary not in the project feed");
  const um = feed.unmapped(SYNTHETIC.callers.member);
  check("unknown_mapping_listed_ids_only", um.ok && um.summaryIds.length === 1 && um.summaryIds[0] === SUMMARY.unmapped, "listed by id only");

  const aState = newConsumer(a, pid);
  consume(feed, aState, 3);
  const aCacheBefore = cacheView(aState);
  const aOldCursor = aState.cursor;
  const p1 = feed.read({ callerId: SYNTHETIC.callers.member, projectId: pid, limit: 3 });
  const before = p1.ok ? p1.page.entries.map(e => `${e.position}:${e.summaryId}`) : [];

  // ── Phase 2: late update, stale generation, revoke A on the row, then change the row.
  const marks = buildPhase2(feed);
  const p1Again = feed.read({ callerId: SYNTHETIC.callers.member, projectId: pid, limit: 3 });
  const after = p1Again.ok ? p1Again.page.entries.map(e => `${e.position}:${e.summaryId}`) : [];
  check("stable_replay_positions", JSON.stringify(before) === JSON.stringify(after), "first page keeps positions and ids after late updates");

  const aOldCursorPoll = feed.read({ callerId: a, projectId: pid, cursor: aOldCursor, limit: MAX_PAGE_LIMIT });
  consume(feed, aState, 3);
  const aCacheAfter = cacheView(aState);
  const aFreshSnapshot = feed.read({ callerId: a, projectId: pid, limit: MAX_PAGE_LIMIT });
  const aLookupSession = feed.lookupCitation(a, pid, handoffSession.ref);
  const aLookupPostRevokeCommit = feed.lookupCitation(a, pid, POST_REVOKE.commit.ref);
  const bSnapshot = feed.read({ callerId: b, projectId: pid, limit: MAX_PAGE_LIMIT });
  const bLookupSession = feed.lookupCitation(b, pid, handoffSession.ref);
  const bLookupPostRevokeCommit = feed.lookupCitation(b, pid, POST_REVOKE.commit.ref);
  const pollEntries = aOldCursorPoll.ok ? aOldCursorPoll.page.entries.filter(e => e.summaryId === SUMMARY.handoff) : [];
  check("a_old_cursor_known_id_retraction", aOldCursorPoll.ok && pollEntries.length === 1 && pollEntries[0]!.op === "retract" &&
    pollEntries[0]!.generation === "1" && Object.keys(pollEntries[0]!).sort().join() === "generation,op,position,projectId,reason,summaryId",
    `old cursor yields one minimal retraction at seq ${marks.revokeASeqs.join(",")}; post-revoke change at seq ${marks.postRevokeSeq} absent`);
  check("a_cache_evicted", aState.summaries.get(SUMMARY.handoff)?.content === null && aCacheAfter.find(x => x.summaryId === SUMMARY.handoff)?.text === null,
    "A's cached handoff content evicted, other summaries kept");
  check("a_fresh_snapshot_no_content", aFreshSnapshot.ok && leaks(aFreshSnapshot).length === 0 &&
    aFreshSnapshot.page.entries.filter(e => e.summaryId === SUMMARY.handoff).every(e => e.op !== "upsert"), "fresh authorised snapshot: tombstone and retraction only");
  check("citation_lookup_refused", [aLookupSession, aLookupPostRevokeCommit, bLookupSession, bLookupPostRevokeCommit]
    .every(r => JSON.stringify(r) === JSON.stringify(feed.lookupCitation(a, pid, "Synthetic/T28#404"))), "revoked, never-visible and absent citations refused identically");
  check("b_never_saw_row", bSnapshot.ok && !bSnapshot.page.entries.some(e => e.summaryId === SUMMARY.handoff) && leaks(bSnapshot).length === 0,
    "B's snapshot has no handoff id, position, content or citation");
  check("no_leak_to_a_or_b", leaks([aOldCursorPoll, aCacheAfter, aFreshSnapshot, aLookupSession, aLookupPostRevokeCommit, bSnapshot, bLookupSession, bLookupPostRevokeCommit]).length === 0,
    "post-revoke text, commit and session ref absent from every A/B response");
  const memberLookup = feed.lookupCitation(SYNTHETIC.callers.member, pid, POST_REVOKE.commit.ref);

  // Handoff: the replacement caller resolves the session and CommitLink commit; B and the outsider cannot,
  // and their refusal for a present citation is identical to the one for an absent citation.
  const replacement = SYNTHETIC.callers.replacement;
  const handoff = {
    replacementCaller: replacement,
    resolvedSession: feed.lookupCitation(replacement, pid, handoffSession.ref),
    resolvedCommitLink: feed.lookupCommitLink(replacement, pid, handoffSession.ref, commit17.ref),
    resolvedCommitCitation: feed.lookupCitation(replacement, pid, commit17.ref),
    commitVisibleLinkUnavailable: {
      commit: feed.lookupCitation(b, pid, commit17.ref),
      link: feed.lookupCommitLink(b, pid, handoffSession.ref, commit17.ref),
      absentLink: feed.lookupCommitLink(b, pid, "codex/absent-session", commit17.ref),
    },
    edgeWithoutRecord: {
      commit: feed.lookupCitation(replacement, pid, POST_REVOKE.commit.ref),
      link: feed.lookupCommitLink(replacement, pid, handoffSession.ref, POST_REVOKE.commit.ref),
    },
    unauthorizedPresent: feed.lookupCitation(b, pid, handoffSession.ref),
    unauthorizedAbsent: feed.lookupCitation(b, pid, "codex/absent-session"),
    outsiderPresent: feed.lookupCitation(SYNTHETIC.callers.outsider, pid, handoffSession.ref),
  };
  check("handoff_replacement_resolves", handoff.resolvedSession.ok && handoff.resolvedSession.summaryIds.includes(SUMMARY.handoff) &&
    handoff.resolvedCommitLink.ok && handoff.resolvedCommitLink.summaryId === SUMMARY.handoff &&
    JSON.stringify(handoff.resolvedCommitLink.commitLink) === JSON.stringify(attributionRecord().commitLink),
    "replacement caller resolves the session and the typed CommitLink relation from the handoff summary");
  const cv = handoff.commitVisibleLinkUnavailable;
  check("commit_visible_link_unavailable", cv.commit.ok && cv.commit.summaryIds.includes(SUMMARY.pr) && !cv.commit.summaryIds.includes(SUMMARY.handoff) &&
    !cv.link.ok && JSON.stringify(cv.link) === JSON.stringify(cv.absentLink), "B sees the commit via the PR summary; the CommitLink is refused like an absent link");
  const ewr = handoff.edgeWithoutRecord;
  check("edge_without_record_no_link", ewr.commit.ok && !ewr.link.ok && JSON.stringify(ewr.link) === JSON.stringify(cv.absentLink) &&
    handoff.resolvedCommitLink.ok && handoff.resolvedCommitLink.evidence === commitLink17.ref,
    "follow-up commit has an observed edge but no stored CommitLink record: typed link unavailable; the pinned record resolves");
  check("unauthorized_present_equals_absent", !handoff.unauthorizedPresent.ok &&
    JSON.stringify(handoff.unauthorizedPresent) === JSON.stringify(handoff.unauthorizedAbsent) &&
    JSON.stringify(handoff.outsiderPresent) === JSON.stringify(handoff.unauthorizedAbsent), "present and absent lookups refused identically");
  const attribution = attributionRecord();
  check("commit_link_matches_producer", JSON.stringify(Object.values(attribution.commitLink)) === JSON.stringify(attribution.producerCitation.slice(1)) &&
    attribution.prMembership.observedHead === attribution.commitLink.commitSha, "four CommitLink fields equal the producer citation; PR head matches");
  check("attribution_separate_provenance", new Set([attribution.prMembership.citation, attribution.actorRegistration.citation, attribution.action.citation,
    attribution.assignment.citation]).size === 4 && attribution.assignment.assignee !== attribution.action.actor,
    "membership, registration, action and assignment cited separately; assignment not inferred from the action");
  check("contribution_unknown", attribution.contribution === null && cached !== null && cached.claims.contribution === null,
    "contribution unknown while the hosted lookup is unsupported");

  const second = consume(feed, member, 3);
  const memberSeesChange = member.summaries.get(SUMMARY.handoff)?.content?.text === POST_REVOKE.text;
  check("member_sees_change", memberSeesChange && memberLookup.ok, "a caller who keeps access sees the changed row and can look up its citation");
  const pr = member.summaries.get(SUMMARY.pr);
  check("late_update_applied", second.ok && pr?.generation === 3n, `late generation 3 at seq ${marks.lateUpdateSeq} applied`);
  check("stale_generation_ignored", member.ignoredStale >= 1 && pr?.content?.text.startsWith("T28#17 gained") === true, `generation 2 at seq ${marks.staleSeq} ignored`);

  // ── Phase 3: the session's sharing is withdrawn for everyone after member cached generation 2.
  const { revokeSourceSeqs } = buildPhase3(feed);
  const third = consume(feed, member, 3);
  check("revoke_after_cached_upsert", third.ok && member.summaries.get(SUMMARY.handoff)?.content === null, `source retraction at seq ${revokeSourceSeqs.join(",")} dropped member's cache`);

  const fresh = newConsumer(SYNTHETIC.callers.member, pid);
  consume(feed, fresh, 2);
  const rawReplay = feed.read({ callerId: SYNTHETIC.callers.member, projectId: pid, limit: MAX_PAGE_LIMIT });
  check("no_inaccessible_content_on_replay", leaks(visible(fresh)).length === 0 && rawReplay.ok && leaks(rawReplay).length === 0,
    "replay from start yields tombstones and retractions, no revoked-source content");

  const outsider = feed.read({ callerId: SYNTHETIC.callers.outsider, projectId: pid });
  const stolen = member.cursor ? feed.read({ callerId: SYNTHETIC.callers.outsider, projectId: pid, cursor: member.cursor }) : outsider;
  check("cross_caller_denied", !outsider.ok && outsider.error === "not_found_or_forbidden" && !stolen.ok && stolen.error === "not_found_or_forbidden",
    "other-workspace caller denied, with and without a borrowed cursor");
  const revoked = newConsumer(SYNTHETIC.callers.revokedLater, pid);
  const rv = consume(feed, revoked);
  check("revoked_caller_denied", !rv.ok && revoked.summaries.size === 0, "caller whose project grant was revoked sees nothing");
  const bFinal = feed.read({ callerId: b, projectId: pid, limit: MAX_PAGE_LIMIT });
  check("caller_scoped_positions", bFinal.ok && bFinal.page.highWater === bFinal.page.entries.length &&
    bFinal.page.entries.every((e, i) => e.position === i + 1) && JSON.stringify(bFinal) === JSON.stringify(bSnapshot),
    "B's positions are dense 1..n and unchanged by work it cannot see");
  // Highest-generation fencing: PR #17 gen 3 arrived before gen 2; revoking pr17 must still evict gen 3.
  const fence = new SyntheticProjectSummaryFeed();
  buildPhase1(fence); buildPhase2(fence);
  const fenced = newConsumer(SYNTHETIC.callers.member, pid);
  consume(fence, fenced);
  fence.revokeAccess(SYNTHETIC.callers.member, pr17.ref);
  consume(fence, fenced);
  check("revoke_evicts_highest_generation", fenced.summaries.get(SUMMARY.pr)?.generation === 3n && fenced.summaries.get(SUMMARY.pr)?.content === null &&
    visible(fenced).every(v => !v.content.citations.some(c => c.ref === pr17.ref) || v.summaryId === SUMMARY.handoff),
    "retraction at the highest written generation evicts cached gen 3 despite gen 2 arriving last");
  const overLimit = feed.read({ callerId: SYNTHETIC.callers.member, projectId: pid, limit: MAX_PAGE_LIMIT + 1 });
  check("limit_bound_refused", !overLimit.ok && overLimit.error === "invalid_request", `limit > ${MAX_PAGE_LIMIT} refused`);

  const finalVisible = visible(member).map(v => ({ summaryId: v.summaryId, generation: v.generation }));
  return {
    schema: RECEIPT_SCHEMA, fixture: FIXTURE_SCHEMA, synthetic: true, productionReads: false, credentialsUsed: false, network: false, deployOrActivation: false,
    project: { ...SYNTHETIC.project },
    citations: [pr17.ref, commit17.ref, handoffSession.ref],
    feedDigest: feed.digest(),
    consumer: { invocation: CONSUMER_INVOCATION, callerId: member.callerId,
      pages: [first, second, third].reduce((n, r) => n + (r.ok ? r.pages : 0), 0),
      ignoredStale: member.ignoredStale, finalVisible, stateDigest: sha256(JSON.stringify(visible(member))) },
    revocationProbe: { aCacheBefore, aOldCursorPoll, aCacheAfter, aFreshSnapshot, aLookupSession, aLookupPostRevokeCommit,
      bSnapshot, bLookupSession, bLookupPostRevokeCommit, memberSeesChange },
    attribution, handoff,
    checks, pass: checks.every(c => c.pass),
  };
}
