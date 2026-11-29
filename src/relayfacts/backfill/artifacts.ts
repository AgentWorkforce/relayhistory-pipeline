/**
 * Build evidence read from a session's own canonical events (docs/proposals/relayfacts-features.md,
 * "Policy changes": "built" is anchored in evidence). A session analysis samples tool calls, not their
 * results, so the commits a session pushed, the pull requests it opened, the files it touched and the
 * task it was delegated are taken here, at harvest, from the transcript itself.
 *
 * Output is bounded metadata only: repository slugs, branch names, short commit ids, PR URLs,
 * repository-relative paths, task ids, and the event id and time each came from. No transcript text.
 *
 *   push       `To <remote>` followed by `<old>..<new>  <src> -> <dst>` or `* [new branch] <src> -> <dst>`
 *   commit     `[<branch> <sha>] <subject>` (git commit without -q)
 *   pr         a github.com pull URL, kept only for a repository the session pushed to or is attributed to;
 *              `created` only when it is in the successful result paired by tool_use_id with the session's own
 *              `gh pr create` call, else `mention` (a listed or viewed PR: a link key, never build evidence)
 *   task       `Delegated task <id>` in a user or history event (never the generic `startup-*` ids)
 *   files      the events' files_touched, anchored at the repository root
 */
import { repoRelative } from "../features/extract.ts";
import { utc } from "../features/types.ts";
import { slugFromRemote } from "./locate.ts";
import { runsPrCreate, shellCommand } from "../features/commands.ts";

export interface ArtifactEvent { eventId: string; at: string | null }
export interface SessionArtifacts {
  pushes: Array<ArtifactEvent & { repo: string; branch: string; sha: string | null }>;
  commits: Array<ArtifactEvent & { sha: string; branch: string | null }>;
  /** `via` is absent in corpora harvested before it existed: read as `mention`. */
  prs: Array<ArtifactEvent & { url: string; via?: "created" | "mention" }>;
  taskRefs: Array<ArtifactEvent & { ref: string }>;
  files: Array<ArtifactEvent & { path: string }>;
  /** Feature branches the session created or pushed (`command`) or was told to work on or review (`mention`). */
  branches: Array<ArtifactEvent & { branch: string; via: "command" | "mention" }>;
}

/** The canonical event table: one row per event of the session (the analysis's own `rootEventCount` counts these). */
export const CANONICAL_EVENT_TABLE = "convergence_events";
/** Names the rule a count was made under; a count under any other (or none) is stale and is collected again. */
export const ROOT_EVENT_BASIS = "root-events-v2";
export interface RootEvents { basis: typeof ROOT_EVENT_BASIS; since: string; until: string; events: number; inWindow: number; undated: number }
/**
 * The root session's own canonical events, counted in full against the collection window [since, until): how many
 * carry a valid time (`events`), how many of those fall inside (`inWindow`), and how many have none (`undated`). Only
 * event rows count (catalog, directory and marker rows carry the directory's or derived times), and only the root's
 * own: the identity is the analysis's (session-analysis/evidence.ts `evidenceSessionId`), so a row whose `session_id`
 * is another session, or that carries a `subagent_id` (a subagent's event, stored under the root's session id), is a
 * related session's activity and never places this one in the window. Seal admits a session by `inWindow` alone.
 */
export function rootEventCount(rows: ReadonlyArray<{ table: string; row: Record<string, unknown> }>, sessionId: string, since: string, until: string): RootEvents {
  const from = utc(since), to = utc(until);
  if (from === null || to === null) throw new Error("rootEventCount: since and until must be valid instants");
  let events = 0, inWindow = 0, undated = 0;
  for (const { table, row } of rows) {
    if (table !== CANONICAL_EVENT_TABLE || row.session_id !== sessionId) continue;
    // A subagent's row (any subagent id other than none) is its own session's; an unreadable one is not the root's.
    if (row.subagent_id !== undefined && row.subagent_id !== null && row.subagent_id !== "") continue;
    const t = timeOf(row.ts);
    if (t === null) { undated++; continue; }
    events++;
    if (t >= from && t < to) inWindow++;
  }
  return { basis: ROOT_EVENT_BASIS, since: from, until: to, events, inWindow, undated };
}

/** Whether an artifacts row holds a current count for this window (else `artifacts` collects it again). */
export function hasRootEvents(a: unknown, since: string, until: string): boolean {
  const r = (a as { rootEvents?: Record<string, unknown> } | null)?.rootEvents;
  const n = (v: unknown) => typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
  return !!r && typeof r === "object" && r.basis === ROOT_EVENT_BASIS && r.since === utc(since) && r.until === utc(until)
    && n(r.events) && n(r.inWindow) && n(r.undated) && (r.inWindow as number) <= (r.events as number);
}

export const ARTIFACT_BOUNDS = { pushes: 200, commits: 200, prs: 50, taskRefs: 10, files: 500, branches: 50 } as const;
const BRANCH_COMMANDS = [
  /\bgit\s+push\b(?:\s+-{1,2}[A-Za-z-]+)*\s+(?:-u\s+)?origin\s+(?:HEAD:)?(?:refs\/heads\/)?([A-Za-z0-9._-]+\/[A-Za-z0-9._/-]+)/gu,
  /\bgit\s+(?:checkout|switch)\s+(?:-b|-B|-c|-C|--create)\s+([A-Za-z0-9._-]+\/[A-Za-z0-9._/-]+)/gu,
  /\bgit\s+worktree\s+add\s+(?:-q\s+)?(?:-b|-B)\s+([A-Za-z0-9._-]+\/[A-Za-z0-9._/-]+)/gu,
];
/** A branch named in a brief: `branch <name>`, `Branch under review: <name>`, `on branch <name>`; the name must hold a slash. */
const BRANCH_MENTION = /\b[Bb]ranch(?: under review)?[:\s]+`?([A-Za-z0-9._-]+\/[A-Za-z0-9._/-]*[A-Za-z0-9_-])`?/gu;

const PUSH_BLOCK = /To ((?:https:\/\/|git@)github\.com[:/][A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+?(?:\.git)?)\s*\n((?:[ \t]+[^\n]*\n?)+)/gu;
const PUSH_LINE = /^\s+(?:\+?\s*([0-9a-f]{7,40})\.\.\.?([0-9a-f]{7,40})|\*\s+\[new branch\])\s+([A-Za-z0-9._/-]+)\s+->\s+([A-Za-z0-9._/-]+)/gmu;
const COMMIT_LINE = /^\[([A-Za-z0-9._/-]+)(?: \(root-commit\))? ([0-9a-f]{7,40})\] /gmu;
const PR_URL = /https:\/\/github\.com\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)\/pull\/([0-9]{1,10})(?![0-9A-Za-z_-])/gu;
const TASK = /Delegated task ([A-Za-z0-9][A-Za-z0-9._:-]{2,127})/gu;
const DEFAULT_BRANCH = /^(?:main|master|trunk|HEAD)$/u;

const text = (v: unknown) => (typeof v === "string" ? v : v == null ? "" : JSON.stringify(v));
/** The strict validator sees the original text: an impossible date (2099-02-30) is undated, never rolled over. */
const timeOf = (v: unknown) => (typeof v === "string" ? utc(v) : null);

export function extractArtifacts(rows: ReadonlyArray<{ table: string; row: Record<string, unknown> }>, attributedRepo: string | null): SessionArtifacts {
  const out: SessionArtifacts = { pushes: [], commits: [], prs: [], taskRefs: [], files: [], branches: [] };
  const seen = { pushes: new Set<string>(), commits: new Set<string>(), prs: new Set<string>(), taskRefs: new Set<string>(), files: new Set<string>(), branches: new Set<string>() };
  const addBranch = (ev: ArtifactEvent, raw: string, via: "command" | "mention") => {
    const branch = raw.replace(/[.,:;]+$/u, "");
    if (DEFAULT_BRANCH.test(branch) || branch.startsWith("origin/") || seen.branches.has(branch) || out.branches.length >= ARTIFACT_BOUNDS.branches) return;
    seen.branches.add(branch);
    out.branches.push({ ...ev, branch, via });
  };
  const prCandidates: Array<ArtifactEvent & { url: string; repo: string; via: "created" | "mention" }> = [];
  // A PR is created only by the successful result paired (by tool_use_id) with this session's own `gh pr create`
  // call; adjacency proves nothing.
  const createCalls = new Set<string>();
  const payloadOf = (row: Record<string, unknown>) => ((row.record as { payload?: Record<string, unknown> } | undefined)?.payload ?? {}) as Record<string, unknown>;
  const toolUseIds = (row: Record<string, unknown>): string[] => {
    const ids = new Set<string>();
    const p = payloadOf(row).tool_use_id;
    if (typeof p === "string" && p) ids.add(p);
    for (const c of Array.isArray(row.tool_calls) ? row.tool_calls : []) {
      const id = (c as { toolUseId?: unknown }).toolUseId;
      if (typeof id === "string" && id) ids.add(id);
    }
    return [...ids];
  };
  const failed = (row: Record<string, unknown>) => {
    const p = payloadOf(row);
    return p.error_signal != null || /^(?:error|failed|failure)$/iu.test(String(p.result_status ?? row.tool_status ?? ""));
  };
  for (const { table, row } of rows) {
    if (table !== "convergence_events") continue;
    const ev: ArtifactEvent = { eventId: String(row.event_id ?? ""), at: timeOf(row.ts) };
    if (!ev.eventId) continue;
    const type = String(row.type ?? "");
    const body = text(row.content);
    if (type === "tool_result" || row.kind === "tool_result") {
      for (const block of body.matchAll(PUSH_BLOCK)) {
        const repo = slugFromRemote(block[1]!);
        if (!repo) continue;
        for (const line of block[2]!.matchAll(PUSH_LINE)) {
          const branch = line[4]!;
          const key = `${repo}\u0000${branch}\u0000${line[2] ?? ""}`;
          if (seen.pushes.has(key) || out.pushes.length >= ARTIFACT_BOUNDS.pushes) continue;
          seen.pushes.add(key);
          out.pushes.push({ ...ev, repo, branch, sha: line[2]?.toLowerCase() ?? null });
          if (branch.includes("/")) addBranch(ev, branch, "command");
        }
      }
      for (const m of body.matchAll(COMMIT_LINE)) {
        const sha = m[2]!.toLowerCase();
        if (seen.commits.has(sha) || out.commits.length >= ARTIFACT_BOUNDS.commits) continue;
        seen.commits.add(sha);
        out.commits.push({ ...ev, sha, branch: DEFAULT_BRANCH.test(m[1]!) ? null : m[1]! });
      }
      const created = !failed(row) && toolUseIds(row).some((id) => createCalls.has(id));
      for (const m of body.matchAll(PR_URL)) prCandidates.push({ ...ev, url: `https://github.com/${m[1]}/${m[2]}/pull/${m[3]}`.toLowerCase(), repo: `${m[1]}/${m[2]}`.toLowerCase(), via: created ? "created" : "mention" });
    }
    // A create call is read from the structured tool call (its name and command argument), never the text body.
    if (type === "tool_call" || row.kind === "tool_call") for (const c of Array.isArray(row.tool_calls) ? row.tool_calls : []) {
      const call = c as { name?: unknown; args?: unknown; toolUseId?: unknown; isError?: unknown };
      const command = shellCommand(typeof call.name === "string" ? call.name : null, call.args);
      if (command !== null && call.isError !== true && runsPrCreate(command) && typeof call.toolUseId === "string" && call.toolUseId) createCalls.add(call.toolUseId);
    }
    if (type === "tool_call" || row.kind === "tool_call") for (const re of BRANCH_COMMANDS) for (const m of body.matchAll(re)) addBranch(ev, m[1]!, "command");
    if (type === "user" || type === "history") for (const m of body.matchAll(BRANCH_MENTION)) addBranch(ev, m[1]!, "mention");
    if (type === "user" || type === "history") for (const m of body.matchAll(TASK)) {
      const ref = m[1]!.replace(/[.:]+$/u, "");
      if (ref.startsWith("startup-") || seen.taskRefs.has(ref) || out.taskRefs.length >= ARTIFACT_BOUNDS.taskRefs) continue;
      seen.taskRefs.add(ref);
      out.taskRefs.push({ ...ev, ref });
    }
    if (Array.isArray(row.files_touched)) for (const p of row.files_touched) {
      const rel = typeof p === "string" ? repoRelative(p) : null;
      if (!rel || seen.files.has(rel) || out.files.length >= ARTIFACT_BOUNDS.files) continue;
      seen.files.add(rel);
      out.files.push({ ...ev, path: rel });
    }
  }
  const repos = new Set([...out.pushes.map((p) => p.repo), ...(attributedRepo ? [attributedRepo] : [])]);
  for (const pr of prCandidates) {
    if (!repos.has(pr.repo) || out.prs.length >= ARTIFACT_BOUNDS.prs) continue;
    if (seen.prs.has(pr.url)) {
      // A PR first seen and later created by this session is created, and its evidence is the creation result
      // (its event and time), never the earlier view.
      if (pr.via === "created") for (const p of out.prs) if (p.url === pr.url && p.via !== "created") { p.via = "created"; p.eventId = pr.eventId; p.at = pr.at; }
      continue;
    }
    seen.prs.add(pr.url);
    out.prs.push({ eventId: pr.eventId, at: pr.at, url: pr.url, via: pr.via });
  }
  return out;
}
