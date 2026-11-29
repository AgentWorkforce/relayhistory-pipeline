/**
 * Stage 1 (docs/proposals/relayfacts-features.md, "Derivation"): one session analysis snapshot becomes
 * the session's facts: what was asked (with the person's own words), what was built, the gaps, the
 * rationale, and the keys that link it to other sessions of the same feature.
 *
 * Pure and deterministic. Every stored text (asks, quotes, claims, gaps, decisions, the title) passes the
 * scrubber unchanged or is dropped (counted in `dropped`), as in the first-slice extractor. Identifiers
 * (branch names, commit ids, PR URLs, task refs, repository-relative paths, migration names) are kept as
 * matched by their patterns and are not scrubbed. Quotes come only from `human-message` references, at
 * most QUOTE_MAX characters, cut at a word boundary, so every quote is a verbatim substring of the
 * whitespace-collapsed reference text (the benchmark's grounding check). Commits, PRs, branches and
 * migrations are read from the tool evidence itself, never from a claim; a PR or commit URL the session
 * only saw is a link key, not build evidence.
 */
import { createHash } from "node:crypto";
import { scrubText } from "../../shared/vendor.ts";
import { runsPrCreate, shellCommand } from "./commands.ts";
import { githubSlug } from "./repo.ts";
import type { AnalysisClaim, SessionAnalysisSnapshot, SessionEvidenceReference } from "../../session-analysis/engine/session-analysis-result.ts";
import type { SessionArtifacts } from "../backfill/artifacts.ts";
import type { AskedItem, BuiltItem, EvidencePointer, GapItem, LinkKeys, Quote, RationaleItem, SessionContext, SessionFacts, SessionKey } from "./types.ts";
import { textCompare, utc } from "./types.ts";

export const QUOTE_MAX = 300;
export const QUOTES_PER_ASKED = 3;
export const TEXT_MAX = 300;
export const TITLE_MAX = 120;

const DEFAULT_BRANCHES = new Set(["main", "master", "trunk", "develop", "head", "origin", "production", "staging"]);
const SOURCE_ROOTS = new Set(["src", "packages", "apps", "lib", "libs", "services", "crates", "cmd", "internal", "scripts", "docs", "supabase", "flows", "test", "tests", "e2e", "infra", "stacks", "deploy", "runbooks", "config", "docker", "benchmarks", "agent", "macos", "gtk", "desktop-core", "web"]);
const GITHUB_URL = /https:\/\/github\.com\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)\/(pull\/[0-9]{1,10}|commit\/[0-9a-f]{7,40})(?![A-Za-z0-9_-])/gu;
const COMMIT_LINE = /^\[([A-Za-z0-9._/-]+)(?: \(root-commit\))? ([0-9a-f]{7,40})\] /gmu;
const BRANCH_COMMANDS = [
  /\bgit (?:checkout|switch) (?:-b|-B|-c|-C|--create) ([A-Za-z0-9._/-]+)/gu,
  /\bgit worktree add (?:-b|-B) ([A-Za-z0-9._/-]+)/gu,
  /\bgit push\b[^\n]*?\borigin (?:HEAD:)?([A-Za-z0-9._/-]+)/gu,
];
const FLAG = /\b[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)*_ENABLED\b/gu;
const BRIEF_BRANCH = /\b[Bb]ranch(?: under review)?[:\s]+`?([A-Za-z0-9._-]+\/[A-Za-z0-9._/-]*[A-Za-z0-9_-])`?/gu;
/** A commit id in a brief: 7 to 40 hex characters standing alone (both a letter and a digit are required below). */
const BRIEF_SHA = /(?<![0-9A-Za-z_./-])([0-9a-f]{7,40})(?![0-9A-Za-z_/-])/gu;
const MIGRATION = /(?:^|\/)(?:migrations?|drizzle|db\/migrate)\/([^/]+\.(?:sql|ts|js))$/iu;
const USABLE = new Set(["high", "medium"]);

const collapse = (text: string) => text.replace(/\s+/gu, " ").trim();
export const stableId = (parts: unknown) => createHash("sha256").update(JSON.stringify(parts)).digest("hex").slice(0, 16);

/** True when the scrubber leaves the text exactly as it is. */
export function scrubClean(text: string): boolean {
  try {
    return scrubText(text) === text;
  } catch {
    return false;
  }
}

/** The text cut at a word boundary to at most `max` characters, never mid-word unless one word is longer. */
export function cutWords(text: string, max: number): string {
  if (text.length <= max) return text;
  const head = text.slice(0, max);
  const space = head.lastIndexOf(" ");
  return (space > max / 2 ? head.slice(0, space) : head).trimEnd();
}

/** A repository-relative path, anchored like the first-slice topic: never a home directory. Null when it cannot be anchored. */
export function repoRelative(path: string): string | null {
  const raw = path.replace(/\\/gu, "/");
  const absolute = /^(?:\/|~|[A-Za-z]:\/)/u.test(raw);
  let parts = raw.split("/").filter((p) => p !== "" && p !== ".");
  // A leading `~` is the home directory (absolute); anywhere else it, like `..`, is refused.
  if (parts[0] === "~") parts = parts.slice(1);
  if (parts.some((p) => p === ".." || p === "~")) return null;
  if (absolute) {
    const root = parts.findIndex((p) => SOURCE_ROOTS.has(p.toLowerCase()));
    if (root < 0) return null;
    parts = parts.slice(root);
  }
  return parts.length ? parts.join("/") : null;
}

/** `owner/name` of a GitHub remote or slug, by the one exact parser (repo.ts); null for anything else. */
export function normalizeRepo(value: string | null | undefined): string | null {
  return githubSlug(value);
}

const featureBranch = (name: string) => {
  const b = name.trim().replace(/^refs\/heads\//u, "").replace(/^origin\//u, "");
  return b && !DEFAULT_BRANCHES.has(b.toLowerCase()) && !b.startsWith("-") ? b : null;
};

interface Ctx {
  key: SessionKey;
  refs: Map<string, SessionEvidenceReference>;
  dropped: Record<string, number>;
}
const drop = (ctx: Ctx, reason: string) => { ctx.dropped[reason] = (ctx.dropped[reason] ?? 0) + 1; };

function pointer(ref: SessionEvidenceReference): EvidencePointer {
  return { source: ref.source, sessionId: ref.sessionId, refId: ref.id, kind: ref.kind ?? null, at: ref.at ?? null };
}

function pointers(ctx: Ctx, ids: readonly string[]): EvidencePointer[] {
  const out: EvidencePointer[] = [];
  const seen = new Set<string>();
  for (const id of ids) {
    const ref = ctx.refs.get(id);
    if (ref && !seen.has(id)) { seen.add(id); out.push(pointer(ref)); }
  }
  return out;
}

const earliest = (ps: readonly EvidencePointer[]) => ps.map((p) => p.at).filter((t): t is string => !!t && Number.isFinite(Date.parse(t))).sort(textCompare)[0] ?? null;

/** A usable claim: high or medium confidence, at least one resolvable citation, scrub-clean text within bounds. */
function usable(ctx: Ctx, claim: AnalysisClaim | undefined, what: string): { text: string; evidence: EvidencePointer[] } | null {
  if (!claim || typeof claim.text !== "string") return null;
  if (!USABLE.has(claim.confidence)) { drop(ctx, `${what}_low_confidence`); return null; }
  const evidence = pointers(ctx, claim.evidenceIds ?? []);
  if (!evidence.length) { drop(ctx, `${what}_uncited`); return null; }
  const text = cutWords(collapse(claim.text), TEXT_MAX);
  if (!text) return null;
  if (!scrubClean(text)) { drop(ctx, `${what}_scrub`); return null; }
  return { text, evidence };
}

const words = (t: string) => new Set(t.toLowerCase().split(/[^a-z0-9]+/u).filter((w) => w.length > 2));

/**
 * The run of whole sentences of `message` (whitespace-collapsed) that best matches `intent`, at most
 * QUOTE_MAX characters: a verbatim substring of the collapsed message. A message's opening is often a
 * transport or task preamble, so the start of the message is not assumed to be the request.
 */
export function bestQuote(message: string, intent: string): string {
  const text = collapse(message);
  if (text.length <= QUOTE_MAX) return text;
  const want = words(intent);
  const starts = [0, ...[...text.matchAll(/[.!?]\s+(?=\S)/gu)].map((m) => m.index! + m[0].length)];
  let best = "", bestScore = -1;
  const overlap = (t: string) => {
    if (!want.size) return 0;
    const have = words(t);
    let shared = 0;
    for (const w of want) if (have.has(w)) shared++;
    return shared / want.size;
  };
  for (const start of starts) {
    const candidate = cutWords(text.slice(start), QUOTE_MAX);
    // The window's match, with a half-weight bonus when its first sentence is itself the match, so a
    // window that opens with leftover preamble loses to one that opens on the request.
    const first = /^.*?[.!?](?=\s|$)/u.exec(candidate)?.[0] ?? candidate;
    const score = overlap(candidate) + 0.5 * overlap(first);
    if (score > bestScore) { best = candidate; bestScore = score; }
  }
  return best;
}

function quotes(ctx: Ctx, evidence: readonly EvidencePointer[], intent: string): Quote[] {
  const out: Quote[] = [];
  const seen = new Set<string>();
  for (const p of evidence) {
    if (p.kind !== "human-message" || out.length >= QUOTES_PER_ASKED) continue;
    const ref = ctx.refs.get(p.refId);
    const text = bestQuote(ref?.summary ?? "", intent);
    if (!text || seen.has(text)) continue;
    if (!scrubClean(text)) { drop(ctx, "quote_scrub"); continue; }
    seen.add(text);
    out.push({ text, at: p.at, evidence: p });
  }
  return out;
}

/**
 * Ids of the session's own successful `gh pr create` tool calls. A tool-call reference is keyed by `id`, its
 * summary starts with the tool name and its detail is the JSON of the allowed arguments (session-evidence.ts);
 * a truncated detail, a non-shell tool or a command that only mentions the words abstains (commands.ts).
 */
export function createCallIds(snapshot: SessionAnalysisSnapshot): Set<string> {
  const ids = new Set<string>();
  for (const ref of snapshot.evidence?.references ?? []) {
    if (ref.kind !== "tool-call" || ref.isError === true || ref.truncated || !ref.detail) continue;
    let args: unknown;
    try { args = JSON.parse(ref.detail); } catch { continue; }
    const command = shellCommand((ref.summary ?? "").split(":")[0]!.trim(), args);
    if (command !== null && runsPrCreate(command)) ids.add(ref.id);
  }
  return ids;
}

/** Commits, PRs, branches and migrations read from the tool evidence (references' summary and detail). */
function evidenceArtifacts(ctx: Ctx, snapshot: SessionAnalysisSnapshot) {
  const commits = new Map<string, { at: string | null; branch: string | null; p: EvidencePointer }>();
  const prs = new Map<string, { at: string | null; p: EvidencePointer }>();
  /** PR and commit URLs the session only saw (a `gh pr list`, a doc, a log): link keys, never build evidence. */
  const seenPrs = new Set<string>();
  const seenCommits = new Set<string>();
  const branches = new Set<string>();
  // A PR is built by this session only in the successful result paired with its own `gh pr create` call: the
  // analysis gives a tool-call reference the call's id (its `id`; its own `toolCallId` is null) and the result the
  // same id as `toolCallId` (session-evidence.ts). Adjacency, or a summary naming the command, proves nothing.
  const createCalls = createCallIds(snapshot);
  for (const ref of snapshot.evidence?.references ?? []) {
    if (ref.kind !== "tool-result" && ref.kind !== "tool-call") continue;
    const body = `${ref.summary ?? ""}\n${ref.detail ?? ""}`;
    const created = ref.kind === "tool-result" && ref.isError !== true && !!ref.toolCallId && createCalls.has(ref.toolCallId);
    for (const m of body.matchAll(GITHUB_URL)) {
      const [, owner, repo, tail] = m;
      if (tail!.startsWith("pull/")) {
        const url = `https://github.com/${owner}/${repo}/${tail}`.toLowerCase();
        if (created && !prs.has(url)) prs.set(url, { at: ref.at ?? null, p: pointer(ref) });
        else seenPrs.add(url);
      } else seenCommits.add(tail!.slice("commit/".length).toLowerCase());
    }
    if (ref.kind === "tool-result") for (const m of body.matchAll(COMMIT_LINE)) {
      const branch = featureBranch(m[1]!);
      const sha = m[2]!.toLowerCase();
      if (branch) branches.add(branch);
      if (!commits.has(sha)) commits.set(sha, { at: ref.at ?? null, branch, p: pointer(ref) });
    }
    if (ref.kind === "tool-call") for (const re of BRANCH_COMMANDS) for (const m of body.matchAll(re)) {
      const branch = featureBranch(m[1]!);
      if (branch) branches.add(branch);
    }
  }
  return { commits, prs, branches, seenPrs, seenCommits };
}

/**
 * The opening of a Codex approval review: the harness hands the assessor the agent history of another session whose
 * action awaits approval ("The following is the Codex agent history whose request action ..." and, on a later round,
 * "... added since your last approval assessment"). Read only from the session's first human message, by time.
 */
const APPROVAL_ASSESSOR = /^The following is the Codex agent history (?:whose request action you are assessing|added since your last approval assessment)(?:[.:\r\n]|$)/u;
export function isApprovalAssessor(snapshot: SessionAnalysisSnapshot): boolean {
  if (snapshot.source !== "codex") return false;
  const human = (snapshot.evidence?.references ?? []).filter((r) => r.kind === "human-message");
  const first = human.filter((r) => utc(r.at) !== null).sort((x, y) => textCompare(utc(x.at)!, utc(y.at)!))[0] ?? human[0];
  return !!first && APPROVAL_ASSESSOR.test((first.detail ?? first.summary ?? "").trimStart());
}

/** Stage 1: the facts of one session analysis. */
export function extractSessionFacts(snapshot: SessionAnalysisSnapshot, context: SessionContext = {}, artifacts?: SessionArtifacts): SessionFacts {
  const key: SessionKey = { source: snapshot.source, sessionId: snapshot.sessionId };
  // Every time canonical UTC (types.ts utc), so text order is time order downstream.
  snapshot = { ...snapshot, evidence: snapshot.evidence ? { ...snapshot.evidence, references: (snapshot.evidence.references ?? []).map((r) => ({ ...r, at: utc(r.at) })) } : snapshot.evidence };
  const refs = new Map<string, SessionEvidenceReference>();
  for (const ref of snapshot.evidence?.references ?? []) if (!refs.has(ref.id)) refs.set(ref.id, ref);
  const ctx: Ctx = { key, refs, dropped: {} };
  const u = snapshot.understanding;
  const asked: AskedItem[] = [];
  const built: BuiltItem[] = [];
  const gaps: GapItem[] = [];
  const rationale: RationaleItem[] = [];
  const statuses: string[] = [];

  const outcomes = u?.outcomes ?? [];
  outcomes.forEach((outcome, oi) => {
    statuses.push(outcome.status);
    const intent = usable(ctx, outcome.intent, "asked");
    const askedId = intent ? stableId([key, "asked", oi, intent.text]) : null;
    if (intent && askedId) asked.push({ id: askedId, text: intent.text, quotes: quotes(ctx, intent.evidence, intent.text), at: earliest(intent.evidence), session: key, outcomeId: outcome.id ?? null, evidence: intent.evidence });
    (outcome.changes ?? []).forEach((change, ci) => {
      const c = usable(ctx, change, "built");
      if (c) built.push({ id: stableId([key, "built", oi, ci, c.text]), kind: "claim", what: c.text, ref: null, at: earliest(c.evidence), session: key, outcomeId: outcome.id ?? null, evidence: c.evidence });
    });
    const gap = (kind: GapItem["kind"], claim: AnalysisClaim | undefined, idx: number) => {
      const g = usable(ctx, claim, "gap");
      if (g) gaps.push({ id: stableId([key, "gap", kind, oi, idx, g.text]), kind, text: g.text, askedId, at: earliest(g.evidence), session: key, evidence: g.evidence });
    };
    (outcome.contradictions ?? []).forEach((c, i) => gap("diverged", c, i));
    (outcome.remaining ?? []).forEach((c, i) => gap("open", c, i));
    if ((outcome.status === "not-started" || outcome.status === "blocked") && intent && askedId)
      gaps.push({ id: stableId([key, "gap", "unmet", oi]), kind: "unmet", text: intent.text, askedId, at: earliest(intent.evidence), session: key, evidence: intent.evidence });
    const v = outcome.verification;
    const claimedDone = outcome.status === "implemented" || outcome.status === "reported-complete";
    if (v && (v.value === "failed" || (v.value === "not-observed" && claimedDone))) {
      const evidence = pointers(ctx, v.evidenceIds ?? []);
      const text = cutWords(collapse(v.explanation ?? ""), TEXT_MAX);
      if (text && scrubClean(text) && (evidence.length || intent))
        gaps.push({ id: stableId([key, "gap", "unverified", oi]), kind: "unverified", text, askedId, at: earliest(evidence.length ? evidence : intent!.evidence), session: key, evidence: evidence.length ? evidence : intent!.evidence });
    }
  });
  // A session analysed before outcomes existed, or with none: its top-level intents are what was asked.
  if (!outcomes.length) (u?.intents ?? []).forEach((claim, i) => {
    const c = usable(ctx, claim, "asked");
    if (c) asked.push({ id: stableId([key, "asked-intent", i, c.text]), text: c.text, quotes: quotes(ctx, c.evidence, c.text), at: earliest(c.evidence), session: key, outcomeId: null, evidence: c.evidence });
  });
  (u?.decisions ?? []).forEach((claim, i) => {
    const c = usable(ctx, claim, "decision");
    if (c) rationale.push({ id: stableId([key, "decision", i, c.text]), kind: "decision", text: c.text, at: earliest(c.evidence), session: key, evidence: c.evidence });
  });
  (u?.constraints ?? []).forEach((claim, i) => {
    const c = usable(ctx, claim, "constraint");
    if (c) rationale.push({ id: stableId([key, "constraint", i, c.text]), kind: "constraint", text: c.text, at: earliest(c.evidence), session: key, evidence: c.evidence });
  });

  const art = evidenceArtifacts(ctx, snapshot);
  for (const [sha, c] of [...art.commits].sort((a, b) => textCompare(a[0], b[0])))
    built.push({ id: stableId([key, "commit", sha]), kind: "commit", what: c.branch ? `commit ${sha.slice(0, 12)} on ${c.branch}` : `commit ${sha.slice(0, 12)}`, ref: sha, at: c.at, session: key, outcomeId: null, evidence: [c.p] });
  for (const [url, pr] of [...art.prs].sort((a, b) => textCompare(a[0], b[0])))
    built.push({ id: stableId([key, "pr", url]), kind: "pr", what: `pull request ${url.replace("https://github.com/", "")}`, ref: url, at: pr.at, session: key, outcomeId: null, evidence: [pr.p] });
  // Build evidence from the transcript itself (backfill/artifacts.ts): cited as `event:<id>` pointers.
  const eventPointer = (e: { eventId: string; at: string | null }): EvidencePointer => ({ source: key.source, sessionId: key.sessionId, refId: `event:${e.eventId}`, kind: "event", at: e.at });
  const pushedBranches = new Set<string>();
  for (const push of artifacts?.pushes ?? []) {
    const branch = featureBranch(push.branch);
    if (branch) pushedBranches.add(branch);
    if (push.sha && !art.commits.has(push.sha)) {
      art.commits.set(push.sha, { at: push.at, branch, p: eventPointer(push) });
      built.push({ id: stableId([key, "push", push.repo, push.branch, push.sha]), kind: "commit", what: `pushed ${push.sha.slice(0, 12)} to ${push.branch}`, ref: push.sha, at: push.at, session: key, outcomeId: null, evidence: [eventPointer(push)] });
    }
  }
  for (const c of artifacts?.commits ?? []) if (!art.commits.has(c.sha)) {
    art.commits.set(c.sha, { at: c.at, branch: c.branch, p: eventPointer(c) });
    if (c.branch && featureBranch(c.branch)) pushedBranches.add(c.branch);
    built.push({ id: stableId([key, "commit-line", c.sha]), kind: "commit", what: c.branch ? `commit ${c.sha.slice(0, 12)} on ${c.branch}` : `commit ${c.sha.slice(0, 12)}`, ref: c.sha, at: c.at, session: key, outcomeId: null, evidence: [eventPointer(c)] });
  }
  for (const pr of artifacts?.prs ?? []) if (pr.via !== "created") art.seenPrs.add(pr.url);
  else if (!art.prs.has(pr.url)) {
    art.prs.set(pr.url, { at: pr.at, p: eventPointer(pr) });
    built.push({ id: stableId([key, "pr", pr.url]), kind: "pr", what: `pull request ${pr.url.replace("https://github.com/", "")}`, ref: pr.url, at: pr.at, session: key, outcomeId: null, evidence: [eventPointer(pr)] });
  }
  for (const b of artifacts?.branches ?? []) { const fb = featureBranch(b.branch); if (fb) pushedBranches.add(fb); }
  // A brief names the work it hands over: a branch ("Branch under review: x/y") or commits ("Review a1b2c3d..e4f5a6b",
  // "landing head 80aea5c4"). Read from the session's human and delegated-instruction references, as link keys only.
  const mentionedCommits = new Set<string>();
  for (const ref of snapshot.evidence?.references ?? []) {
    if (ref.kind !== "human-message" && ref.kind !== "delegated-instruction") continue;
    const body = `${ref.summary ?? ""}\n${ref.detail ?? ""}`;
    for (const m of body.matchAll(BRIEF_BRANCH)) { const fb = featureBranch(m[1]!.replace(/[.,:;]+$/u, "")); if (fb && fb.includes("/")) pushedBranches.add(fb); }
    for (const m of body.matchAll(BRIEF_SHA)) if (/[a-f]/u.test(m[1]!) && /[0-9]/u.test(m[1]!)) mentionedCommits.add(m[1]!.toLowerCase());
  }
  for (const b of pushedBranches) art.branches.add(b);
  const files = new Set<string>();
  for (const f of artifacts?.files ?? []) files.add(f.path);
  for (const f of snapshot.metrics?.filesChanged ?? []) {
    const rel = repoRelative(f.path);
    if (rel) files.add(rel); else drop(ctx, "file_unanchored");
  }
  for (const path of [...files].sort(textCompare)) {
    const m = MIGRATION.exec(path);
    if (m) built.push({ id: stableId([key, "migration", path]), kind: "migration", what: `migration ${m[1]}`, ref: path, at: null, session: key, outcomeId: null, evidence: [] });
  }
  const flags = new Set<string>();
  for (const b of built) if (b.kind === "claim") for (const m of b.what.matchAll(FLAG)) flags.add(m[0]);
  for (const flag of [...flags].sort(textCompare)) {
    const source = built.find((b) => b.kind === "claim" && b.what.includes(flag))!;
    built.push({ id: stableId([key, "flag", flag]), kind: "flag", what: `flag ${flag}`, ref: flag, at: source.at, session: key, outcomeId: source.outcomeId, evidence: source.evidence });
  }

  const times = [...refs.values()].map((r) => r.at).filter((t): t is string => !!t && Number.isFinite(Date.parse(t))).sort(textCompare);
  const branch = context.branch ? featureBranch(context.branch) : null;
  const keys: LinkKeys = {
    repo: normalizeRepo(context.repo),
    branches: [...new Set([...(branch ? [branch] : []), ...art.branches])].sort(textCompare),
    prs: [...new Set([...art.prs.keys(), ...art.seenPrs])].sort(textCompare),
    commits: [...new Set([...art.commits.keys(), ...mentionedCommits, ...art.seenCommits])].sort(textCompare),
    files: [...files].sort(textCompare),
    taskRefs: [...new Set([...(context.taskRef ? [context.taskRef] : []), ...(artifacts?.taskRefs ?? []).map((t) => t.ref)])].sort(textCompare),
    parents: [...new Set((context.parentSessionIds ?? []).filter((p) => p && p !== key.sessionId))].sort(textCompare),
  };
  const titleText = cutWords(collapse(snapshot.title ?? ""), TITLE_MAX);
  return {
    source: key.source,
    sessionId: key.sessionId,
    analyzedAt: utc(snapshot.analyzedAt) ?? snapshot.analyzedAt,
    startedAt: times[0] ?? utc(snapshot.analyzedAt) ?? snapshot.analyzedAt,
    endedAt: times[times.length - 1] ?? utc(snapshot.analyzedAt) ?? snapshot.analyzedAt,
    title: titleText && scrubClean(titleText) ? titleText : asked[0]?.text.slice(0, TITLE_MAX) ?? "Untitled work",
    asked,
    built,
    gaps,
    rationale,
    outcomeStatuses: statuses,
    keys,
    ...(isApprovalAssessor(snapshot) ? { role: "approval_assessor" as const } : {}),
    dropped: ctx.dropped,
  };
}
