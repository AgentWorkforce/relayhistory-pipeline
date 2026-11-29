/** Trust boundaries of the relayfacts tools: output paths, credentials, corpus refusals, build evidence. */
import { createHash } from "node:crypto";
import { afterAll, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, rmSync, symlinkSync, writeFileSync, mkdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { SessionAnalysisSnapshot } from "../../session-analysis/engine/session-analysis-result.ts";
import { CORPUS_FORMAT, loadCorpus, sha256Hex } from "../bench/corpus.ts";
import { extractArtifacts } from "../backfill/artifacts.ts";
import { readPool } from "../backfill/source.ts";
import { deriveState } from "../features/build.ts";
import { extractSessionFacts } from "../features/extract.ts";
import { outsideDir, PrivateDir, REPO_ROOT, writeOutsideFile } from "../out-path.ts";
import { bindScope, readScope } from "../backfill/scope.ts";
import { errorCode, fileName, scopedSessions } from "../backfill/cli.ts";
import { buildFeatures, factsAsOf as factsAt, withCommitBranches } from "../features/build.ts";
import { closeSync, linkSync, lstatSync, openSync, readdirSync, readFileSync, statSync, writeSync } from "node:fs";
import { DEFAULT_LINK_PARAMS, linkSessions } from "../features/link.ts";
import { utc, type ForgeFacts, type SessionFacts } from "../features/types.ts";

const tmp = mkdtempSync(join(tmpdir(), "relayfacts-bounds-"));
const fileNameOf = (harness: string, sessionId: string) => `${createHash("sha256").update(`${harness}\u0000${sessionId}`).digest("hex").slice(0, 32)}.json`;
chmodSync(tmp, 0o700);
afterAll(() => rmSync(tmp, { recursive: true, force: true }));

describe("output paths", () => {
  test("a path inside the repository is refused and nothing is created", () => {
    const target = join(REPO_ROOT, "relayfacts-out-should-not-exist", "nested");
    expect(() => outsideDir(target)).toThrow(/outside this repository/);
    expect(existsSync(join(REPO_ROOT, "relayfacts-out-should-not-exist"))).toBe(false);
  });
  test("a symlink outside that points into the repository is refused", () => {
    const link = join(tmp, "into-repo");
    symlinkSync(REPO_ROOT, link);
    expect(() => outsideDir(join(link, "out"))).toThrow(/outside this repository/);
    expect(existsSync(join(REPO_ROOT, "out"))).toBe(false);
  });
  test("a path outside is created", () => {
    expect(existsSync(outsideDir(join(tmp, "a", "b")))).toBe(true);
  });
});

describe("credentials", () => {
  test("readPool takes the tenant and password out of the environment before connecting", async () => {
    const env: NodeJS.ProcessEnv = { RF_ORG_ID: "org-test", RF_WORKSPACE_ID: "ws-test", PGPASSWORD: "synthetic-secret" };
    const { cfg, pool } = readPool(env, 1);
    expect(cfg).toEqual({ orgId: "org-test", workspaceId: "ws-test" });
    expect(env.PGPASSWORD).toBeUndefined();
    expect(env.RF_ORG_ID).toBeUndefined();
    expect((pool as unknown as { options: { ssl: { rejectUnauthorized: boolean } } }).options.ssl.rejectUnauthorized).toBe(true);
    await pool.end();
  });
  test("a missing variable is refused", () => {
    expect(() => readPool({ RF_ORG_ID: "o", RF_WORKSPACE_ID: "w" }, 1)).toThrow(/PGPASSWORD is not set/);
    expect(() => readPool({ RF_WORKSPACE_ID: "w", PGPASSWORD: "p" }, 1)).toThrow(/RF_ORG_ID is not set/);
  });
});

describe("corpus refusals", () => {
  const write = (name: string, over: { deleteBy?: string; sessionsSha?: string; extra?: boolean; line?: string } = {}) => {
    const dir = join(tmp, name);
    mkdirSync(dir, { recursive: true });
    const sessions = `${over.line ?? ""}\n`;
    const forge = JSON.stringify({ prs: [], commits: [], flags: [] });
    writeFileSync(join(dir, "sessions.jsonl"), sessions, { mode: 0o600 });
    writeFileSync(join(dir, "forge.json"), forge, { mode: 0o600 });
    writeFileSync(join(dir, "manifest.json"), JSON.stringify({
      format: CORPUS_FORMAT, repo: "example/widgets", window: { since: "2026-10-01T00:00:00Z", until: "2026-11-01T00:00:00Z" },
      createdAt: "2026-11-01T00:00:00Z", deleteBy: over.deleteBy ?? "2026-11-20T00:00:00Z",
      files: { "sessions.jsonl": over.sessionsSha ?? sha256Hex(sessions), "forge.json": sha256Hex(forge) }, ...(over.extra ? { note: "x" } : {}),
    }), { mode: 0o600 });
    return dir;
  };
  const now = new Date("2026-11-05T00:00:00Z");
  test("a sound corpus loads", () => expect(loadCorpus(write("ok"), now).sessions).toEqual([]));
  test("past its delete-by date", () => expect(() => loadCorpus(write("old"), new Date("2026-11-21T00:00:00Z"))).toThrow(/delete-by/));
  test("a changed file", () => expect(() => loadCorpus(write("sha", { sessionsSha: "0".repeat(64) }), now)).toThrow(/sha256/));
  test("an unknown manifest field", () => expect(() => loadCorpus(write("extra", { extra: true }), now)).toThrow());
  test("a context field outside the schema", () => {
    const line = JSON.stringify({ source: "claude", sessionId: "s", context: { secretToken: "x" }, snapshot: { source: "claude", sessionId: "s" } });
    expect(() => loadCorpus(write("ctx", { line }), now)).toThrow();
  });
  test("too many parent ids", () => {
    const line = JSON.stringify({ source: "claude", sessionId: "s", context: { parentSessionIds: Array.from({ length: 17 }, (_, i) => `p${i}`) }, snapshot: { source: "claude", sessionId: "s" } });
    expect(() => loadCorpus(write("parents", { line }), now)).toThrow(/parentSessionIds/);
  });
});

describe("build evidence", () => {
  const ref = (id: string, kind: string, summary: string, detail: string | null = null) => ({ id, kind, at: "2026-11-10T10:00:00Z", summary, detail, source: "claude", sessionId: "s", truncated: false, isError: null, toolCallId: null, locator: { eventUid: null, toolUseId: null, fileEditId: null } });
  const snap = (refs: unknown[]) => ({ source: "claude", sessionId: "s", title: "t", analyzedAt: "2026-11-20T00:00:00.000Z", evidence: { references: refs }, metrics: { filesChanged: [] }, understanding: { intents: [], constraints: [], decisions: [], outcomes: [] } }) as unknown as SessionAnalysisSnapshot;
  test("a listed or viewed PR and a viewed commit URL are link keys, never built", () => {
    const f = extractSessionFacts(snap([
      ref("c1", "tool-call", "gh pr list -R example/widgets"),
      ref("r1", "tool-result", "gh pr list", "https://github.com/example/widgets/pull/7\nhttps://github.com/example/widgets/pull/8"),
      ref("r2", "tool-result", "read docs", "see https://github.com/example/widgets/commit/abc1234def"),
    ]));
    expect(f.built.filter((b) => b.kind === "pr" || b.kind === "commit")).toEqual([]);
    expect(f.keys.prs.length).toBe(2);
    expect(f.keys.commits).toEqual(["abc1234def"]);
  });
  test("only the successful result paired with the session's own gh pr create is built", () => {
    // Shaped like session-evidence.ts: the call reference's id is the call id; its own toolCallId is null.
    const call = { ...ref("k1", "tool-call", "Bash", JSON.stringify({ command: "cd repo && gh pr create --fill" })), toolCallId: null };
    const paired = { ...ref("r1", "tool-result", "ok", "https://github.com/example/widgets/pull/9"), toolCallId: "k1", isError: false };
    expect(extractSessionFacts(snap([call, paired])).built.filter((b) => b.kind === "pr").map((b) => b.ref)).toEqual(["https://github.com/example/widgets/pull/9"]);
    // Adjacent but another call's result, a failed result, or a result whose summary only names the command: not built.
    const otherCall = { ...ref("k2", "tool-call", "Bash", JSON.stringify({ command: "gh pr list" })), toolCallId: null };
    // Calls that only mention the command: quoted, in a comment, in a non-shell tool, or truncated.
    const echo = { ...call, detail: JSON.stringify({ command: 'echo "gh pr create" && gh pr list' }) };
    const comment = { ...call, detail: JSON.stringify({ command: "gh pr list # then gh pr create" }) };
    const notShell = { ...call, summary: "Read" };
    const truncated = { ...call, truncated: true };
    for (const [c, r] of [[call, { ...paired, toolCallId: "k2" }], [call, { ...paired, isError: true }], [call, { ...paired, toolCallId: null, summary: "gh pr create" }], [{ ...call, isError: true }, paired], [echo, paired], [comment, paired], [notShell, paired], [truncated, paired]] as const) {
      const f = extractSessionFacts(snap([c, otherCall, r]));
      expect(f.built.filter((b) => b.kind === "pr")).toEqual([]);
      expect(f.keys.prs).toEqual(["https://github.com/example/widgets/pull/9"]);
    }
  });
  test("transcript artifacts: a created PR versus a listed one; tag pushes are not branches", () => {
    const ev = (id: string, type: string, content: string, payload: Record<string, unknown> = {}, toolCalls?: unknown[]) => ({ table: "convergence_events", row: { event_id: id, ts: "2026-11-10T10:00:00Z", type, content, record: { payload }, ...(toolCalls ? { tool_calls: toolCalls } : {}) } });
    const call = (id: string, command: string, name = "Bash") => ev(`c-${id}`, "tool_call", command, { tool_use_id: id }, [{ name, args: { command }, toolUseId: id, isError: false }]);
    const art = extractArtifacts([
      call("u1", "gh pr list"), ev("2", "tool_result", "https://github.com/example/widgets/pull/1", { tool_use_id: "u1" }),
      call("u3", "gh pr create --fill"), ev("4", "tool_result", "https://github.com/example/widgets/pull/2", { tool_use_id: "u3", result_status: "success" }),
      // adjacency to a create call proves nothing: another call's result, and a failed paired result
      call("u5", "gh pr create --fill"), ev("6", "tool_result", "https://github.com/example/widgets/pull/3", { tool_use_id: "zz" }),
      call("u7", "gh pr create --fill"), ev("8", "tool_result", "https://github.com/example/widgets/pull/4", { tool_use_id: "u7", result_status: "error" }),
      // a call that only quotes the command, and a non-shell tool, paired with a PR URL result
      call("u9", 'echo "gh pr create"'), ev("10", "tool_result", "https://github.com/example/widgets/pull/5", { tool_use_id: "u9" }),
      call("u11", "gh pr create --fill", "WebFetch"), ev("12", "tool_result", "https://github.com/example/widgets/pull/6", { tool_use_id: "u11" }),
      ev("13", "tool_result", "To https://github.com/example/widgets.git\n * [new tag]         v1.2.3 -> v1.2.3\n"),
    ], "example/widgets");
    expect(art.prs.map((p) => [p.url.split("/").pop(), p.via])).toEqual([["1", "mention"], ["2", "created"], ["3", "mention"], ["4", "mention"], ["5", "mention"], ["6", "mention"]]);
    expect(art.branches).toEqual([]);
    expect(art.pushes).toEqual([]);
  });
});

describe("branch landing", () => {
  test("a branch whose tip is long before the feature's first session is not its landing", () => {
    const s: SessionFacts = { source: "claude", sessionId: "s", analyzedAt: "2026-10-05T00:00:00.000Z", startedAt: "2026-10-05T00:00:00.000Z", endedAt: "2026-10-05T01:00:00.000Z", title: "t", asked: [], built: [], gaps: [], rationale: [], outcomeStatuses: [], dropped: {}, keys: { repo: "example/widgets", branches: ["feat/empty"], prs: [], commits: [], files: [], taskRefs: [], parents: [] } };
    const forge = { prs: [], commits: [], flags: [], branches: [{ name: "feat/empty", landed: true, landedAt: "2026-09-01T00:00:00.000Z", tipAt: "2026-09-01T00:00:00.000Z" }] };
    expect(deriveState([s], forge, "2026-10-06T00:00:00.000Z").state).not.toBe("shipped");
    const later = { ...forge, branches: [{ ...forge.branches[0]!, landedAt: "2026-10-05T00:30:00.000Z", tipAt: "2026-10-05T00:30:00.000Z" }] };
    expect(deriveState([s], later, "2026-10-06T00:00:00.000Z").state).toBe("shipped");
  });
});

describe("flag defaults from docs", () => {
  test("tables win, prose names a single setting, value settings are not gates", async () => {
    const { flagDefaults } = await import("../backfill/forge.ts");
    const md = [
      "| `ALPHA_ENABLED` | Default on: off with `false` |",
      "Ingest commits through the log behind `LOG_COMMIT`, default off.",
      "The `ALPHA_ENABLED` switch defaults to off in old builds.",
      "`WAIT_MS` defaults to off when unset.",
      "Both `ONE_FLAG` and `TWO_FLAG` are off by default.",
    ].join("\n");
    const m = flagDefaults(md);
    expect(m.get("ALPHA_ENABLED")).toBe(true);
    expect(m.get("LOG_COMMIT")).toBe(false);
    expect(m.has("WAIT_MS")).toBe(false);
    expect(m.has("ONE_FLAG")).toBe(false);
  });
});

describe("private output", () => {
  test("directories are 0700, files 0600, names opaque, links refused", () => {
    const dir = PrivateDir.open(join(tmp, "priv"));
    expect(statSync(dir.path).mode & 0o777).toBe(0o700);
    dir.write("a.json", "{}");
    expect(statSync(join(dir.path, "a.json")).mode & 0o777).toBe(0o600);
    const child = dir.child("sessions");
    expect(statSync(child.path).mode & 0o777).toBe(0o700);
    // An existing child that is a link is never followed, for a file or a directory.
    symlinkSync(join(tmp, "elsewhere.json"), join(dir.path, "link.json"));
    expect(() => dir.write("link.json", "x")).toThrow();
    expect(existsSync(join(tmp, "elsewhere.json"))).toBe(false);
    symlinkSync(tmp, join(dir.path, "linkdir"));
    expect(() => dir.child("linkdir")).toThrow();
    for (const bad of ["../x", "a/b", ".hidden", "", "x".repeat(200)]) expect(() => dir.write(bad, "x")).toThrow(/refused output name/);
    expect(fileName({ harness: "claude", sessionId: "s-1" })).toMatch(/^[0-9a-f]{32}\.json$/u);
  });
  test("an existing directory is never re-permissioned: one open to others is refused", () => {
    const shared = join(tmp, "shared");
    mkdirSync(shared);
    chmodSync(shared, 0o755);
    expect(() => PrivateDir.open(shared)).toThrow(/open to group or others/);
    expect(() => writeOutsideFile(join(shared, "forge.json"), "{}")).toThrow(/open to group or others/);
    expect(statSync(shared).mode & 0o777).toBe(0o755);
    expect(existsSync(join(shared, "forge.json"))).toBe(false);
  });
  test("a file output inside the repository is refused, creating nothing", () => {
    expect(() => writeOutsideFile(join(REPO_ROOT, "forge-should-not-exist.json"), "{}")).toThrow(/outside this repository/);
    expect(existsSync(join(REPO_ROOT, "forge-should-not-exist.json"))).toBe(false);
  });
});

describe("collection scope", () => {
  const now = new Date("2026-11-26T00:00:00Z");
  const want = { orgId: "org-a", workspaceId: "ws-a", repos: ["example/widgets"], since: "2026-10-01T00:00:00.000Z", until: "2026-11-01T00:00:00.000Z" };
  test("bound before collection; later commands must match", () => {
    const dir = PrivateDir.open(join(tmp, "scope-ok"));
    expect(() => bindScope(dir, want, now)).toThrow(/--delete-by is required/);
    bindScope(dir, { ...want, deleteBy: "2026-12-10T00:00:00.000Z" }, now);
    expect(statSync(join(dir.path, "scope.json")).mode & 0o777).toBe(0o600);
    expect(bindScope(dir, want, now).deleteBy).toBe("2026-12-10T00:00:00.000Z");
    expect(() => bindScope(dir, { ...want, workspaceId: "ws-b" }, now)).toThrow(/another scope/);
    expect(() => bindScope(dir, { ...want, until: "2026-11-02T00:00:00.000Z" }, now)).toThrow(/another scope/);
    expect(() => readScope(dir, new Date("2026-12-11T00:00:00Z"))).toThrow(/delete-by/);
  });
  test("retention is at most 30 days", () => {
    expect(() => bindScope(PrivateDir.open(join(tmp, "scope-long")), { ...want, deleteBy: "2027-02-01T00:00:00.000Z" }, now)).toThrow(/within 30 days/);
  });
  test("a --sessions list is cut to the scope and the directory, whatever the file claims", () => {
    const scope = { format: "relayfacts-scope/1" as const, ...want, deleteBy: "2026-12-10T00:00:00.000Z" };
    const directory = new Map([["claude\u0000s", "2026-10-10T00:00:00.000Z"], ["claude\u0000t", "2026-10-11T00:00:00.000Z"]]);
    const row = { harness: "claude", sessionId: "s", repo: "example/widgets", status: "ok", lastActivityAt: "1999-01-01T00:00:00Z" };
    const { rows, excluded } = scopedSessions([row, row, { ...row, sessionId: "t", repo: "example/other" }, { ...row, sessionId: "u" }, { ...row, harness: "slack" }, { ...row, sessionId: "t", status: "refused" }, { ...row, sessionId: "t", repo: undefined }], scope, directory);
    expect(rows.map((r) => [r.sessionId, r.lastActivityAt])).toEqual([["s", "2026-10-10T00:00:00.000Z"]]);
    expect(excluded).toEqual({ duplicate: 1, other_repo: 2, not_in_directory_window: 1, not_coding: 1, not_located: 1 });
  });
  test("log lines carry fixed codes, never messages", () => {
    expect(errorCode(Object.assign(new Error("password=hunter2 at host"), { code: "28P01" }))).toBe("pg_28");
    expect(errorCode(new TypeError("leaked text"))).toBe("TypeError");
    expect(errorCode({ code: "has spaces and secrets" })).toBe("error");
    // A plausible-looking but unknown value (a private name, a token) is never echoed: the set is closed.
    expect(errorCode({ reason: "acme_internal_tenant_7" })).toBe("error");
    expect(errorCode({ code: "ENOENT" })).toBe("ENOENT");
    expect(errorCode({ reason: "canonical_projection_incomplete" })).toBe("canonical_projection_incomplete");
  });
});

describe("strict as-of", () => {
  test("a replay at T is invariant to everything observed after T", () => {
    const T = "2026-10-05T12:00:00.000Z";
    const ev = (at: string | null) => ({ source: "claude", sessionId: "s", refId: "r", kind: "tool-result", at });
    const base: SessionFacts = { source: "claude", sessionId: "s", analyzedAt: "2026-10-06T00:00:00.000Z", startedAt: "2026-10-05T10:00:00.000Z", endedAt: "2026-10-05T11:00:00.000Z", title: "t",
      asked: [{ id: "a", text: "add a retry", quotes: [], at: "2026-10-05T10:00:00.000Z", session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [ev("2026-10-05T10:00:00.000Z")] }],
      built: [{ id: "b", kind: "commit", what: "commit", ref: "aaaaaaa", at: "2026-10-05T10:30:00.000Z", session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [ev("2026-10-05T10:30:00.000Z")] }],
      gaps: [], rationale: [], outcomeStatuses: ["implemented"], dropped: {},
      keys: { repo: "example/widgets", branches: ["feat/x"], prs: [], commits: ["aaaaaaa"], files: [], taskRefs: [], parents: [] } };
    // The same session observed later: it ran on past T, with later evidence, mentions, statuses and keys.
    const later: SessionFacts = { ...base, title: "A title written after the session ended", endedAt: "2026-10-05T15:00:00.000Z", outcomeStatuses: ["superseded"],
      asked: [{ ...base.asked[0]!, evidence: [...base.asked[0]!.evidence, ev("2026-10-05T14:00:00.000Z")], quotes: [{ text: "later words", at: "2026-10-05T14:00:00.000Z", evidence: ev("2026-10-05T14:00:00.000Z") }] }],
      built: [...base.built, { ...base.built[0]!, id: "c", ref: "bbbbbbb", at: "2026-10-05T14:00:00.000Z", evidence: [ev("2026-10-05T14:00:00.000Z")] }],
      keys: { ...base.keys, branches: ["feat/x", "feat/y"], commits: ["aaaaaaa", "bbbbbbb", "ccccccc"], prs: ["https://github.com/example/widgets/pull/1"], files: ["src/a.ts"] } };
    const other: SessionFacts = { ...base, sessionId: "o", startedAt: "2026-10-05T13:00:00.000Z", endedAt: "2026-10-05T13:30:00.000Z", keys: { ...base.keys, commits: ["ccccccc"] } };
    // What a snapshot taken at T would hold: the session still running (its last reference at T).
    const atT: SessionFacts = { ...base, endedAt: T };
    const replay = JSON.stringify(buildFeatures([later, other], { asOf: T }));
    expect(replay).toBe(JSON.stringify(buildFeatures([atT], { asOf: T })));
    const [f] = JSON.parse(replay);
    expect(f.built.map((b: { ref: string }) => b.ref)).toEqual(["aaaaaaa"]);
    expect(f.asked[0].quotes).toEqual([]);
    expect(f.state).toBe("in_progress");
    expect(replay).not.toContain("written after");
    // An item's untimed pointer survives with the item (grounding needs it mid-session).
    const untimed: SessionFacts = { ...base, built: [{ ...base.built[0]!, evidence: [ev(null)] }] };
    expect(buildFeatures([untimed], { asOf: T })[0]!.built[0]!.evidence).toHaveLength(1);
  });
});

describe("round-2 controls", () => {
  const now = new Date("2026-11-26T00:00:00Z");
  const want = { orgId: "org-a", workspaceId: "ws-a", repos: ["example/widgets", "example/gadgets"], since: "2026-10-01T00:00:00.000Z", until: "2026-11-01T00:00:00.000Z" };
  const deleteBy = new Date(Date.now() + 10 * 86_400_000).toISOString();
  test("a first bind needs an empty directory; a concurrent incompatible initialisation fails", () => {
    const dir = PrivateDir.open(join(tmp, "r2-populated"));
    dir.child("sessions").write("0".repeat(32) + ".json", "{}");
    expect(() => bindScope(dir, { ...want, deleteBy }, now)).toThrow(/empty --out/);
    const fresh = PrivateDir.open(join(tmp, "r2-race"));
    fresh.create("scope.json", JSON.stringify({ format: "relayfacts-scope/1", ...want, orgId: "org-b", deleteBy }));
    expect(() => bindScope(fresh, { ...want, deleteBy }, now)).toThrow(/another scope/);
    expect(() => fresh.create("scope.json", "{}")).toThrow();
  });
  test("seal admits only rows stamped with this scope, and only the exact repository set", async () => {
    const { main } = await import("../backfill/cli.ts");
    const dir = PrivateDir.open(join(tmp, "r2-seal"));
    const scope = bindScope(dir, { ...want, deleteBy });
    const forgePath = join(tmp, "r2-forge.json");
    writeFileSync(forgePath, JSON.stringify({ prs: [], commits: [], flags: [] }), { mode: 0o600 });
    const sessions = dir.child("sessions");
    const row = (scopeIdValue: string) => JSON.stringify({ scope: scopeIdValue, source: "claude", sessionId: "s1", context: {}, snapshot: { source: "claude", sessionId: "s1" } });
    const args = (repos: string) => ["seal", "--out", dir.path, "--repo", repos, "--since", want.since, "--until", want.until, "--forge", forgePath];
    sessions.write(fileName({ harness: "claude", sessionId: "s1" }), row("stale-scope"));
    await expect(main(args("example/widgets,example/gadgets"))).rejects.toThrow(/not collected under this scope/);
    sessions.write(fileName({ harness: "claude", sessionId: "s1" }), row(scope.id));
    await expect(main(args("example/widgets"))).rejects.toThrow(/exactly/);
    // A row whose name is not its own key's is refused too.
    sessions.write("f".repeat(32) + ".json", row(scope.id));
    await expect(main(args("example/widgets,example/gadgets"))).rejects.toThrow(/not collected under this scope/);
  });
  test("located rows from another collection, or with no scope stamp, are excluded", () => {
    const scope = { format: "relayfacts-scope/1" as const, ...want, deleteBy, id: "scope-1" };
    const directory = new Map([["claude\u0000s", "2026-10-10T00:00:00.000Z"]]);
    const row = { harness: "claude", sessionId: "s", repo: "example/widgets", status: "ok" };
    expect(scopedSessions([{ ...row, scope: "scope-1" }], scope, directory).rows).toHaveLength(1);
    expect(scopedSessions([row, { ...row, scope: "scope-2" }], scope, directory).excluded).toEqual({ other_collection: 2 });
  });
  test("private reads check the opened file; writes replace atomically", () => {
    const dir = PrivateDir.open(join(tmp, "r2-io"));
    writeFileSync(join(dir.path, "open.json"), "{}", { mode: 0o644 });
    expect(() => dir.read("open.json")).toThrow(/open to group or others/);
    dir.write("a.json", "one");
    linkSync(join(dir.path, "a.json"), join(dir.path, "alias.json"));
    expect(() => dir.read("a.json")).toThrow(/hard links/);
    // Replacing a file never opens it: the old inode (and its other name) keeps the old content.
    dir.write("a.json", "two");
    expect(dir.read("a.json")).toBe("two");
    expect(readFileSync(join(dir.path, "alias.json"), "utf8")).toBe("one");
    expect(statSync(join(dir.path, "a.json")).mode & 0o777).toBe(0o600);
    expect(readdirSync(dir.path).filter((n) => n.startsWith(".tmp-"))).toEqual([]);
    expect(lstatSync(join(dir.path, "a.json")).nlink).toBe(1);
  });
  test("refusal messages never echo a file's own values", () => {
    const line = JSON.stringify({ source: "claude", sessionId: "s", context: { "private-field-name": "x" }, snapshot: { source: "claude", sessionId: "s" } });
    const dir = join(tmp, "r2-msg");
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const sessions = `${line}\n`, forge = JSON.stringify({ prs: [], commits: [], flags: [] });
    writeFileSync(join(dir, "sessions.jsonl"), sessions, { mode: 0o600 });
    writeFileSync(join(dir, "forge.json"), forge, { mode: 0o600 });
    writeFileSync(join(dir, "manifest.json"), JSON.stringify({ format: CORPUS_FORMAT, repo: "example/widgets", window: { since: "2026-10-01T00:00:00Z", until: "2026-11-01T00:00:00Z" }, createdAt: "2026-11-01T00:00:00Z", deleteBy: "2026-11-20T00:00:00Z", files: { "sessions.jsonl": sha256Hex(sessions), "forge.json": sha256Hex(forge) } }), { mode: 0o600 });
    let message = "";
    try { loadCorpus(dir, new Date("2026-11-05T00:00:00Z")); } catch (error) { message = (error as Error).message; }
    expect(message).toMatch(/unknown field/);
    expect(message).not.toContain("private-field-name");
  });
  test("a branch the mirror shows only after the cut never links an earlier replay", () => {
    const sha = "a".repeat(40);
    const later = { prs: [], flags: [], commits: [], branches: [{ name: "feat/later", landed: true, landedAt: "2099-01-01T00:00:00.000Z", tipAt: "2099-01-01T00:00:00.000Z", commits: [sha] }] };
    const base = { source: "claude", analyzedAt: "2026-10-01T00:00:00.000Z", title: "t", asked: [], built: [], gaps: [], rationale: [], outcomeStatuses: [], dropped: {} };
    const s1: SessionFacts = { ...base, sessionId: "s1", startedAt: "2026-10-01T10:00:00.000Z", endedAt: "2026-10-01T11:00:00.000Z", keys: { repo: "example/widgets", branches: ["feat/later"], prs: [], commits: [], files: [], taskRefs: [], parents: [] } };
    const s2: SessionFacts = { ...base, sessionId: "s2", startedAt: "2026-10-01T12:00:00.000Z", endedAt: "2026-10-01T13:00:00.000Z", keys: { repo: "example/widgets", branches: [], prs: [], commits: ["aaaaaaa"], files: [], taskRefs: [], parents: [] } };
    const built = buildFeatures([s1, s2], { asOf: "2026-11-01T00:00:00.000Z", forge: later, link: { ...DEFAULT_LINK_PARAMS, intent: false } });
    expect(built.length).toBe(2);
    expect(built.every((f) => f.state !== "shipped")).toBe(true);
  });
});

describe("round-2 re-review controls", () => {
  test("PR creation abstains on anything that could print another URL or hide what runs", async () => {
    const { runsPrCreate, shellCommand } = await import("../features/commands.ts");
    for (const ok of ["gh pr create --fill", "cd repo && gh pr create --title \"fix (x): y\" --body 'a; b'", "git push -u origin feat/x && gh pr create -f", "GH_TOKEN=x gh pr create -f"])
      expect(runsPrCreate(ok)).toBe(true);
    for (const bad of ["cat <<'EOF'\ngh pr create --fill\nhttps://github.com/o/r/pull/5\nEOF", "gh pr create --fill || gh pr view --json url", "echo \"gh pr create\"",
      "gh pr list # gh pr create", "gh pr create --body \"$(cat b.md)\"", "gh pr create -f | tee x", "git pull && gh pr create -f", "gh pr create -f &", "gh pr create; gh pr view", "gh pr create --title \"open"])
      expect(runsPrCreate(bad)).toBe(false);
    expect(shellCommand("shell", { command: ["bash", "-lc", "gh pr create --fill"] })).toBe("gh pr create --fill");
    expect(shellCommand("exec_command", { cmd: "gh pr create --fill" })).toBe("gh pr create --fill");
    expect(shellCommand("Read", { command: "gh pr create" })).toBeNull();
  });
  test("an interrupted append loses only the torn line on resume", () => {
    const dir = PrivateDir.open(join(tmp, "r3-append"));
    dir.append("log.jsonl", `${JSON.stringify({ n: 1 })}\n`);
    // A torn write: half a line, no newline (an interrupted earlier run).
    const fd = openSync(join(dir.path, "log.jsonl"), "a");
    writeSync(fd, "{\"n\":2,\"half");
    closeSync(fd);
    dir.append("log.jsonl", `${JSON.stringify({ n: 3 })}\n`);
    const rows = dir.read("log.jsonl").split("\n").filter(Boolean).flatMap((l) => { try { return [JSON.parse(l)]; } catch { return []; } });
    expect(rows).toEqual([{ n: 1 }, { n: 3 }]);
  });
  test("a write that fails partway keeps the old file and leaves no temporary", () => {
    const dir = PrivateDir.open(join(tmp, "r3-write"));
    dir.write("a.json", "old");
    expect(() => dir.write("a.json", Symbol("not data") as unknown as string)).toThrow();
    expect(dir.read("a.json")).toBe("old");
    expect(readdirSync(dir.path).filter((n: string) => n.startsWith(".tmp-"))).toEqual([]);
  });
  test("create is exclusive and atomic: a racing initialisation fails cleanly", () => {
    const dir = PrivateDir.open(join(tmp, "r3-race"));
    const scope = { orgId: "org-a", workspaceId: "ws-a", repos: ["example/widgets"], since: "2026-10-01T00:00:00.000Z", until: "2026-11-01T00:00:00.000Z", deleteBy: new Date(Date.now() + 86_400_000).toISOString() };
    // Another process creates scope.json between this bind's emptiness check and its create.
    const create = dir.create.bind(dir);
    (dir as unknown as { create: typeof create }).create = (name, data) => { create(name, JSON.stringify({ format: "relayfacts-scope/1", ...scope, orgId: "org-b" })); create(name, data); };
    expect(() => bindScope(dir, scope)).toThrow(/another collection initialised/);
    expect(JSON.parse(dir.read("scope.json")).orgId).toBe("org-b");
  });
  test("resume never skips an unsafe planted file: has() refuses it", () => {
    const dir = PrivateDir.open(join(tmp, "r3-has"));
    writeFileSync(join(dir.path, "x.json"), "{}", { mode: 0o644 });
    expect(() => dir.has("x.json")).toThrow(/open to group or others/);
  });
  test("seal refuses an artifacts row from another scope", async () => {
    const { main } = await import("../backfill/cli.ts");
    const dir = PrivateDir.open(join(tmp, "r3-seal"));
    const want = { orgId: "org-a", workspaceId: "ws-a", repos: ["example/widgets"], since: "2026-10-01T00:00:00.000Z", until: "2026-11-01T00:00:00.000Z" };
    const scope = bindScope(dir, { ...want, deleteBy: new Date(Date.now() + 86_400_000).toISOString() });
    const name = fileName({ harness: "claude", sessionId: "s1" });
    dir.child("sessions").write(name, JSON.stringify({ scope: scope.id, source: "claude", sessionId: "s1", context: {}, snapshot: { source: "claude", sessionId: "s1" } }));
    dir.child("artifacts").write(name, JSON.stringify({ scope: "another", harness: "claude", sessionId: "s1", artifacts: {} }));
    const forgePath = join(tmp, "r3-forge.json");
    writeFileSync(forgePath, JSON.stringify({ prs: [], commits: [], flags: [] }), { mode: 0o600 });
    await expect(main(["seal", "--out", dir.path, "--repo", "example/widgets", "--since", want.since, "--until", want.until, "--forge", forgePath])).rejects.toThrow(/artifacts row was not collected under this scope for this session/);
  });
  test("forge: when each commit reached the default branch, and how that is known", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const repo = join(tmp, "r3-git");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    git(["init", "-q", "-b", "main"], "2026-10-01T00:00:00Z");
    commit("base.txt", "2026-10-01T00:00:00Z");
    git(["checkout", "-q", "-b", "feat/merged"], "2026-10-02T00:00:00Z");
    const merged = commit("merged.txt", "2026-10-02T00:00:00Z");
    git(["checkout", "-q", "main"], "2026-10-03T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "merge", "feat/merged"], "2026-10-05T00:00:00Z");
    git(["checkout", "-q", "-b", "feat/recut"], "2026-10-06T00:00:00Z");
    const recut = commit("recut.txt", "2026-10-06T00:00:00Z");
    git(["checkout", "-q", "main"], "2026-10-07T00:00:00Z");
    git(["cherry-pick", recut], "2026-10-08T00:00:00Z");
    const direct = commit("direct.txt", "2026-10-09T00:00:00Z");
    const facts = forgeFacts("example/widgets", repo, "2026-09-30T00:00:00Z", "2026-10-31T00:00:00Z", "main", () => []);
    const by = (sha: string) => facts.commits.find((c) => c.sha === sha)!;
    expect([by(merged).defaultAt, by(merged).defaultAtBasis]).toEqual(["2026-10-05T00:00:00.000Z", "merge"]);
    expect([by(recut).onDefaultBranch, by(recut).defaultAtBasis]).toEqual([true, "patch"]);
    expect(Date.parse(by(recut).defaultAt!)).toBe(Date.parse("2026-10-08T00:00:00Z"));
    expect([by(direct).defaultAt, by(direct).defaultAtBasis]).toEqual(["2026-10-09T00:00:00.000Z", "committer"]);
    // As of before the merge, the merged commit is not on the default branch yet (not a base for a session then).
    const { withoutBaseCommits } = await import("../features/build.ts");
    const s = { source: "claude", sessionId: "s", analyzedAt: "2026-10-04T00:00:00.000Z", startedAt: "2026-10-04T00:00:00.000Z", endedAt: "2026-10-04T01:00:00.000Z", title: "", asked: [], built: [], gaps: [], rationale: [], outcomeStatuses: [], dropped: {},
      keys: { repo: "example/widgets", branches: [], prs: [], commits: [merged.slice(0, 7)], files: [], taskRefs: [], parents: [] } } as SessionFacts;
    expect(withoutBaseCommits(s, facts).keys.commits).toEqual([merged.slice(0, 7)]);
    expect(withoutBaseCommits({ ...s, startedAt: "2026-10-06T00:00:00.000Z" }, facts).keys.commits).toEqual([]);
  });
});

describe("round-3 controls", () => {
  test("default selection needs the exact owner/name remote; path-only rows abstain", async () => {
    const { rowInRepo } = await import("../backfill/cli.ts");
    expect(rowInRepo({ gitRepo: "https://github.com/example/widgets.git", projectId: null }, ["example/widgets"])).toBe(true);
    expect(rowInRepo({ gitRepo: "git@github.com:other/widgets.git", projectId: null }, ["example/widgets"])).toBe(false);
    expect(rowInRepo({ gitRepo: null, projectId: "/work/widgets" }, ["example/widgets"])).toBe(false);
  });
  test("a PR viewed on day 1 and created on day 3 is created from the day-3 result", () => {
    const ev = (id: string, ts: string, type: string, content: string, payload: Record<string, unknown> = {}, toolCalls?: unknown[]) => ({ table: "convergence_events", row: { event_id: id, ts, type, content, record: { payload }, ...(toolCalls ? { tool_calls: toolCalls } : {}) } });
    const art = extractArtifacts([
      ev("v1", "2026-10-01T00:00:00Z", "tool_call", "gh pr view 9", { tool_use_id: "a" }, [{ name: "Bash", args: { command: "gh pr view 9" }, toolUseId: "a" }]),
      ev("v2", "2026-10-01T00:00:01Z", "tool_result", "https://github.com/example/widgets/pull/9", { tool_use_id: "a" }),
      ev("c1", "2026-10-03T00:00:00Z", "tool_call", "gh pr create -f", { tool_use_id: "b" }, [{ name: "Bash", args: { command: "gh pr create -f" }, toolUseId: "b" }]),
      ev("c2", "2026-10-03T00:00:01Z", "tool_result", "https://github.com/example/widgets/pull/9", { tool_use_id: "b", result_status: "success" }),
    ], "example/widgets");
    expect(art.prs).toEqual([{ eventId: "c2", at: "2026-10-03T00:00:01.000Z", url: "https://github.com/example/widgets/pull/9", via: "created" }]);
    // As of day 2 the session's facts carry no built PR.
    const snap = { source: "claude", sessionId: "s", title: "t", analyzedAt: "2026-10-04T00:00:00.000Z", evidence: { references: [{ id: "h", kind: "human-message", at: "2026-10-01T00:00:00Z", summary: "x", detail: null, source: "claude", sessionId: "s", truncated: false, isError: null, toolCallId: null, locator: { eventUid: null, toolUseId: null, fileEditId: null } }, { id: "z", kind: "assistant-message", at: "2026-10-03T12:00:00Z", summary: "done", detail: null, source: "claude", sessionId: "s", truncated: false, isError: null, toolCallId: null, locator: { eventUid: null, toolUseId: null, fileEditId: null } }] }, metrics: { filesChanged: [] }, understanding: { intents: [], constraints: [], decisions: [], outcomes: [] } } as unknown as SessionAnalysisSnapshot;
    const f = extractSessionFacts(snap, { repo: "https://github.com/example/widgets" }, art);
    expect(f.built.filter((b) => b.kind === "pr").map((b) => b.at)).toEqual(["2026-10-03T00:00:01.000Z"]);
    expect(factsAt(f, "2026-10-02T00:00:00Z")!.built.filter((b) => b.kind === "pr")).toEqual([]);
  });
  test("seal refuses artifacts swapped between two sessions of the same collection", async () => {
    const { main } = await import("../backfill/cli.ts");
    const dir = PrivateDir.open(join(tmp, "r4-swap"));
    const want = { orgId: "org-a", workspaceId: "ws-a", repos: ["example/widgets"], since: "2026-10-01T00:00:00.000Z", until: "2026-11-01T00:00:00.000Z" };
    const scope = bindScope(dir, { ...want, deleteBy: new Date(Date.now() + 86_400_000).toISOString() });
    const ses = dir.child("sessions"), art = dir.child("artifacts");
    for (const id of ["a", "b"]) ses.write(fileName({ harness: "claude", sessionId: id }), JSON.stringify({ scope: scope.id, source: "claude", sessionId: id, context: {}, snapshot: { source: "claude", sessionId: id } }));
    art.write(fileName({ harness: "claude", sessionId: "a" }), JSON.stringify({ scope: scope.id, harness: "claude", sessionId: "b", artifacts: {} }));
    const forgePath = join(tmp, "r4-forge.json");
    writeFileSync(forgePath, JSON.stringify({ prs: [], commits: [], flags: [] }), { mode: 0o600 });
    await expect(main(["seal", "--out", dir.path, "--repo", "example/widgets", "--since", want.since, "--until", want.until, "--forge", forgePath])).rejects.toThrow(/for this session/);
  });
  test("times compare as instants: offsets and Z agree, and a tip exactly at the cut is excluded", () => {
    const sha = "a".repeat(40);
    const forge = { prs: [], flags: [], commits: [], branches: [
      { name: "feat/at-cut", landed: false, landedAt: null, tipAt: "2026-10-31T19:00:00-05:00", commits: [sha] },
    ] };
    const s = { source: "claude", sessionId: "s", analyzedAt: "2026-10-01T00:00:00.000Z", startedAt: "2026-10-01T00:00:00.000Z", endedAt: "2026-10-01T01:00:00.000Z", title: "", asked: [], built: [], gaps: [], rationale: [], outcomeStatuses: [], dropped: {}, keys: { repo: "example/widgets", branches: [], prs: [], commits: ["aaaaaaa"], files: [], taskRefs: [], parents: [] } } as SessionFacts;
    // 2026-10-31T19:00:00-05:00 is exactly 2026-11-01T00:00:00Z: not before the cut.
    expect(withCommitBranches(s, forge, "2026-11-01T00:00:00Z").keys.branches).toEqual([]);
    expect(withCommitBranches(s, forge, "2026-11-01T00:00:00.001Z").keys.branches).toEqual(["feat/at-cut"]);
    expect(withCommitBranches(s, { ...forge, branches: [{ ...forge.branches[0]!, tipAt: "2026-11-01T00:00:00+00:00" }] }, "2026-11-01T00:00:00Z").keys.branches).toEqual([]);
  });
  test("intent never links sessions with no known repository, or across repositories", () => {
    const one = (id: string, repo: string | null) => ({ source: "claude", sessionId: id, analyzedAt: "2026-10-01T00:00:00.000Z", startedAt: "2026-10-01T00:00:00.000Z", endedAt: "2026-10-01T01:00:00.000Z", title: "inflight lease release on worker crash", asked: [], built: [], gaps: [], rationale: [], outcomeStatuses: [], dropped: {}, keys: { repo, branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] } }) as SessionFacts;
    // Unrelated work in the same corpus gives the shared words their weight.
    const others = ["dashboard palette legend colours", "billing invoice export csv", "search index shard rebalance"].map((t, i) => ({ ...one(`o${i}`, "example/widgets"), title: t }));
    expect(linkSessions([...others, one("a", null), one("b", null)]).groups).toHaveLength(5);
    expect(linkSessions([...others, one("a", null), one("b", "example/widgets")]).groups).toHaveLength(5);
    expect(linkSessions([...others, one("a", "example/widgets"), one("b", "example/other")]).groups).toHaveLength(5);
    expect(linkSessions([...others, one("a", "example/widgets"), one("b", "example/widgets")]).groups).toHaveLength(4);
  });
  test("a log's interior corruption is refused; only a torn final fragment is recoverable", async () => {
    const { parseLines } = await import("../backfill/cli.ts");
    expect(parseLines('{"n":1}\n{"n":2')).toEqual([{ n: 1 }]);
    expect(() => parseLines('{"n":1}\n{"n":2\n{"n":3}\n')).toThrow(/corrupt line/);
    const dir = PrivateDir.open(join(tmp, "r4-log"));
    dir.append("log.jsonl", '{"n":1}\n');
    const fd = openSync(join(dir.path, "log.jsonl"), "a"); writeSync(fd, '{"n":2,"ha'); closeSync(fd);
    dir.append("log.jsonl", '{"n":3}\n');
    expect(dir.read("log.jsonl")).toBe('{"n":1}\n{"n":3}\n');
    expect(parseLines(dir.read("log.jsonl"))).toEqual([{ n: 1 }, { n: 3 }]);
  });
});

describe("round-4 controls", () => {
  test("one exact GitHub parser: a mirror host whose path contains github.com abstains everywhere", async () => {
    const { githubSlug } = await import("../features/repo.ts");
    const { attributeRepo, slugFromRemote } = await import("../backfill/locate.ts");
    for (const ok of ["example/widgets", "github.com/example/widgets", "https://github.com/example/widgets.git", "https://tok@github.com/example/widgets", "ssh://git@github.com/example/widgets.git", "git@github.com:example/widgets.git", "HTTPS://GitHub.com/Example/Widgets/"])
      expect(githubSlug(ok)).toBe("example/widgets");
    for (const bad of ["https://mirror.example/github.com/example/widgets.git", "https://github.com.evil/example/widgets", "https://github.com:8443/example/widgets", "https://github.com/example/widgets/tree/main", "https://github.com/example/widgets?x=1", "git@mirror.example:github.com/example/widgets", "[REDACTED]", "../widgets"])
      expect(githubSlug(bad)).toBeNull();
    expect(slugFromRemote("https://mirror.example/github.com/example/widgets.git")).toBeNull();
    // The catalog's own remote is the strongest attribution: a mirror remote must not become example/widgets.
    const mirror = [{ table: "session_catalog", row: { repo_url: "https://mirror.example/github.com/example/widgets.git", cwd: "/work/widgets" } }];
    expect(attributeRepo(mirror).repo).toBeNull();
    expect(attributeRepo([{ table: "session_catalog", row: { repo_url: "https://github.com/example/widgets.git", cwd: "/work/widgets" } }]).repo).toBe("example/widgets");
    // And a path-only attribution (no owner) is never selected for a scoped collection.
    const { scopedSessions } = await import("../backfill/cli.ts");
    const scope = { format: "relayfacts-scope/1" as const, orgId: "o", workspaceId: "w", repos: ["example/widgets"], since: "2026-10-01T00:00:00.000Z", until: "2026-11-01T00:00:00.000Z", deleteBy: "2026-12-01T00:00:00.000Z", id: "s1" };
    const located = { scope: "s1", harness: "claude", sessionId: "x", status: "ok", ...attributeRepo(mirror) };
    expect(scopedSessions([located], scope, new Map([["claude\u0000x", "2026-10-10T00:00:00.000Z"]])).rows).toEqual([]);
  });
  test("invalid times fail closed: no build from a bad cut, no rolled-over calendar dates", () => {
    for (const bad of ["invalid", "2099-02-30T00:00:00Z", "2026-10-01", "2026-10-01T24:00:00Z", "2026-10-01T00:00:00", "2026-10-01T00:00:00+15:00"]) expect(utc(bad)).toBeNull();
    expect(utc("2026-10-31T19:00:00-05:00")).toBe("2026-11-01T00:00:00.000Z");
    const s = { source: "claude", sessionId: "s", analyzedAt: "2026-10-01T00:00:00.000Z", startedAt: "2026-10-01T00:00:00.000Z", endedAt: "2026-10-01T01:00:00.000Z", title: "", asked: [], built: [], gaps: [], rationale: [], outcomeStatuses: [], dropped: {}, keys: { repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] } } as SessionFacts;
    expect(() => buildFeatures([s], { asOf: "invalid" })).toThrow(/asOf is not a valid/);
    expect(() => parseForge({ prs: [], commits: [{ sha: "a".repeat(40), at: "2099-02-30T00:00:00Z", onDefaultBranch: true }], flags: [] })).toThrow();
  });
});

describe("round-5 controls", () => {
  test("a query, fragment or backslash in what looks like userinfo never makes a mirror github.com, at admission too", async () => {
    const { githubSlug } = await import("../features/repo.ts");
    const { attributeRepo } = await import("../backfill/locate.ts");
    const tricks = ["https://mirror.invalid?@github.com/example/widgets", "https://mirror.invalid#@github.com/example/widgets.git", "https://u@mirror.invalid?x@github.com/example/widgets",
      "https://mirror.invalid\\@github.com/example/widgets", "ssh://git@mirror.invalid?@github.com/example/widgets", "https://github.com/example/widgets#main", "https://git hub@github.com/example/widgets"];
    for (const bad of tricks) {
      expect(githubSlug(bad)).toBeNull();
      // The WHATWG parser really does see another host (or a fragment) in each: the regex alone was not enough.
      if (!/\s/u.test(bad)) { const u = new URL(bad); expect(u.hostname !== "github.com" || u.hash !== "").toBe(true); }
    }
    expect(githubSlug("https://user:tok%40en@github.com/example/widgets.git")).toBe("example/widgets");
    const scope = { format: "relayfacts-scope/1" as const, orgId: "o", workspaceId: "w", repos: ["example/widgets"], since: "2026-10-01T00:00:00.000Z", until: "2026-11-01T00:00:00.000Z", deleteBy: "2026-12-01T00:00:00.000Z", id: "s1" };
    const admit = (remote: string) => {
      const located = { scope: "s1", harness: "claude", sessionId: "x", status: "ok", ...attributeRepo([{ table: "session_catalog", row: { repo_url: remote, cwd: "/work/widgets" } }]) };
      return scopedSessions([located], scope, new Map([["claude\u0000x", "2026-10-10T00:00:00.000Z"]])).rows.length;
    };
    expect(admit("https://github.com/example/widgets.git")).toBe(1);
    expect(admit("https://mirror.invalid/example/widgets.git")).toBe(0);
    for (const bad of tricks) expect(admit(bad)).toBe(0);
  });

  test("an impossible artifact date is undated, not rolled over to the next month", () => {
    const art = extractArtifacts([
      { table: "convergence_events", row: { event_id: "e1", ts: "2099-02-30T00:00:00Z", type: "tool_result", content: "[feat/x abcdef1] add widgets\n" } },
      { table: "convergence_events", row: { event_id: "e2", ts: "2026-10-13T04:59:07.460095Z", type: "tool_result", content: "[feat/x 1234567] more widgets\n" } },
    ], "example/widgets");
    expect(art.commits.map((c) => [c.sha, c.at])).toEqual([["abcdef1", null], ["1234567", "2026-10-13T04:59:07.460Z"]]);
  });

  test("finer-than-millisecond times floor exactly; cuts finer than a millisecond are refused", async () => {
    const { utcCut } = await import("../features/types.ts");
    expect(utc("2026-01-01T00:00:00.123999999Z")).toBe("2026-01-01T00:00:00.123Z");
    expect(utc("2026-01-01T00:00:00.9999Z")).toBe("2026-01-01T00:00:00.999Z");
    expect(utcCut("2026-01-01T00:00:00.123000Z")).toBe("2026-01-01T00:00:00.123Z");
    // Two distinct cuts within one millisecond would compare equal: neither is accepted.
    expect(utcCut("2026-01-01T00:00:00.123000001Z")).toBeNull();
    expect(utcCut("2026-01-01T00:00:00.123400Z")).toBeNull();
    // Strict-before with a millisecond cut is exact on floored evidence.
    const cut = utcCut("2026-01-01T00:00:00.124Z")!;
    expect(utc("2026-01-01T00:00:00.123999Z")! < cut).toBe(true);
    expect(utc("2026-01-01T00:00:00.124001Z")! < cut).toBe(false);
  });

  test("packets and score refuse a run with an impossible delete-by date or cut before writing", async () => {
    const { main } = await import("../bench/cli.ts");
    const dir = PrivateDir.open(join(tmp, "r5-run"));
    const feature = { id: "f1", title: "widgets", repos: ["example/widgets"], state: "in-progress", stateBasis: "analysis", stateReason: "r", rationale: [], links: [], firstAt: "2026-10-01T00:00:00.000Z", updatedAt: "2026-10-02T00:00:00.000Z", sessions: [{ source: "claude", sessionId: "s", role: "founding", startedAt: "2026-10-01T00:00:00.000Z" }], asked: [], built: [], gaps: [] };
    const run = (over: Record<string, unknown>) => JSON.stringify({ format: "relayfacts-features/1", corpus: "c", asOf: "2026-11-01T00:00:00.000Z", deleteBy: "2099-01-01T00:00:00.000Z", features: [feature], ...over });
    const cases: Array<[string, Record<string, unknown>, RegExp]> = [
      ["bad-delete-by.json", { deleteBy: "2099-02-30T00:00:00Z" }, /delete-by/],
      ["bad-as-of.json", { asOf: "2026-11-01T00:00:00.0000001Z" }, /as-of/],
      ["bad-record.json", { features: [{ ...feature, built: [{ kind: "commit", what: "x", at: "2099-02-30T00:00:00Z", evidence: [] }] }] }, /invalid time/],
    ];
    for (const [name, over, why] of cases) {
      dir.write(name, run(over));
      const out = join(tmp, `r5-packets-${name}`);
      expect(() => main(["packets", "--features", join(dir.path, name), "--out", out])).toThrow(why);
      expect(existsSync(join(out, "packets.jsonl"))).toBe(false);
    }
    dir.write("good.json", run({}));
    const out = join(tmp, "r5-packets-good");
    expect(main(["packets", "--features", join(dir.path, "good.json"), "--out", out])).toBe(0);
    expect(existsSync(join(out, "packets.jsonl"))).toBe(true);
  });

  test("every as-of entry point refuses a cut finer than a millisecond, called directly", () => {
    const fine = "2026-01-01T00:00:00.000999Z";
    const s = { source: "claude", sessionId: "s", analyzedAt: "2026-01-01T00:00:00.000Z", startedAt: "2026-01-01T00:00:00.000Z", endedAt: "2026-01-01T00:00:00.000Z", title: "", asked: [], built: [], gaps: [], rationale: [], outcomeStatuses: [], dropped: {}, keys: { repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] } } as SessionFacts;
    const forge = { prs: [], commits: [], flags: [] };
    expect(() => factsAt(s, fine)).toThrow(/millisecond/);
    expect(() => deriveState([s], forge, fine)).toThrow(/millisecond/);
    expect(() => withCommitBranches(s, forge, fine)).toThrow(/millisecond/);
    expect(() => buildFeatures([], { asOf: fine })).toThrow(/millisecond/);
    expect(() => buildFeatures([s], { asOf: fine })).toThrow(/millisecond/);
    // A whole-millisecond cut still works, and a session strictly before it is kept.
    expect(factsAt(s, "2026-01-01T00:00:00.001Z")).not.toBeNull();
  });

  test("offsets stop at ±14:00", () => {
    expect(utc("2026-01-01T00:00:00+14:00")).toBe("2025-12-31T10:00:00.000Z");
    expect(utc("2026-01-01T00:00:00-14:00")).toBe("2026-01-01T14:00:00.000Z");
    for (const bad of ["2026-01-01T00:00:00+14:01", "2026-01-01T00:00:00-14:01", "2026-01-01T00:00:00+14:59", "2026-01-01T00:00:00-14:59"]) expect(utc(bad)).toBeNull();
    expect(utc("2026-01-01T00:00:00+13:59")).toBe("2025-12-31T10:01:00.000Z");
  });

  test("state is prefix-invariant: a PR close or branch landing on or after the cut never changes it", () => {
    const sess = (over: Partial<SessionFacts> = {}) => ({ source: "claude", sessionId: "s", analyzedAt: "2026-11-01T00:00:00.000Z", startedAt: "2026-11-01T00:00:00.000Z", endedAt: "2026-11-01T01:00:00.000Z", title: "", asked: [], built: [], gaps: [], rationale: [], outcomeStatuses: [], dropped: {}, keys: { repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] }, ...over }) as SessionFacts;
    const cut = "2026-11-10T00:00:00.000Z";
    const pr = "https://github.com/example/widgets/pull/1";
    const s1 = sess({ built: [{ kind: "pr", ref: pr, what: "opened #1", at: "2026-11-01T00:30:00.000Z", evidence: [] }] as SessionFacts["built"] });
    const closedAt = (t: string | undefined) => ({ prs: [{ ref: pr, at: "2026-11-01T00:30:00.000Z", state: "closed" as const, ...(t ? { closedAt: t } : {}) }], commits: [], flags: [] });
    expect(deriveState([s1], { prs: [{ ref: pr, at: "2026-11-01T00:30:00.000Z", state: "open" as const }], commits: [], flags: [] }, cut).state).toBe("in_progress");
    expect(deriveState([s1], closedAt("2026-11-09T23:59:59.999Z"), cut).state).toBe("abandoned");
    expect(deriveState([s1], closedAt(cut), cut).state).toBe("in_progress");
    expect(deriveState([s1], closedAt("2026-11-11T00:00:00.000Z"), cut).state).toBe("in_progress");
    expect(deriveState([s1], closedAt(undefined), cut).state).toBe("in_progress");

    // A PR merged Nov 2, and a second branch of the feature (tipped Nov 3) that adds a default-off flag when it lands.
    const s2 = sess({ built: [{ kind: "pr", ref: pr, what: "opened #1", at: "2026-11-01T00:30:00.000Z", evidence: [] }] as SessionFacts["built"], keys: { repo: "example/widgets", branches: ["feat/flagged"], prs: [], commits: [], files: [], taskRefs: [], parents: [] } });
    const landing = (landedAt: string | null) => ({
      prs: [{ ref: pr, at: "2026-11-01T00:30:00.000Z", state: "merged" as const, mergedAt: "2026-11-02T00:00:00.000Z" }], commits: [], flags: [],
      branches: [{ name: "feat/flagged", tipAt: "2026-11-03T00:00:00.000Z", landed: landedAt !== null, landedAt, flagsAdded: ["WIDGETS_NEW_ENABLED"] }],
    });
    const landedUnknown = { ...landing(null), branches: [{ ...landing(null).branches[0]!, landed: true }] };
    expect(deriveState([s2], landing("2026-11-09T00:00:00.000Z"), cut).state).toBe("shipped_off");
    expect(deriveState([s2], landing(cut), cut).state).toBe("shipped");
    expect(deriveState([s2], landing("2026-11-11T00:00:00.000Z"), cut).state).toBe("shipped");
    expect(deriveState([s2], landedUnknown, cut).state).toBe("shipped");
  });

  test("a forge commit matching a built sha counts only when made strictly before the cut", () => {
    const cut = "2026-11-10T00:00:00.000Z";
    const s = { source: "claude", sessionId: "s", analyzedAt: "2026-11-01T00:00:00.000Z", startedAt: "2026-11-01T00:00:00.000Z", endedAt: "2026-11-01T01:00:00.000Z", title: "", asked: [], built: [{ kind: "commit", ref: "abc1234", what: "commit abc1234", at: "2026-11-01T00:30:00.000Z", evidence: [] }], gaps: [], rationale: [], outcomeStatuses: ["superseded"], dropped: {}, keys: { repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] } } as unknown as SessionFacts;
    const forge = (at: string) => ({ prs: [], flags: [], commits: [{ sha: "abc1234" + "0".repeat(33), at, onDefaultBranch: false }] });
    const without = deriveState([s], { prs: [], commits: [], flags: [] }, cut);
    expect(without).toMatchObject({ state: "superseded", basis: "analysis" });
    for (const at of [cut, "2026-11-11T00:00:00.000Z"]) expect(deriveState([s], forge(at), cut)).toEqual(without);
    expect(deriveState([s], forge("2026-11-01T00:30:00.000Z"), cut)).toMatchObject({ state: "in_progress", basis: "forge" });
  });

  test("forge sealed after a later landing never changes an earlier cut (cherry-pick, --no-ff merge, merged revert)", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const cut = "2026-11-10T00:00:00.000Z", after = "2026-11-13T00:00:00.000Z";
    const fixture = (name: string) => {
      const repo = join(tmp, `r9-${name}`);
      mkdirSync(repo);
      const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
      const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
      git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
      commit("base.txt", "2026-11-01T00:00:00Z");
      const seal = () => forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => []);
      return { git, commit, seal };
    };
    const session = (sha: string, branches: string[] = []) => ({ source: "claude", sessionId: "s", analyzedAt: "2026-11-02T01:00:00.000Z", startedAt: "2026-11-02T00:00:00.000Z", endedAt: "2026-11-02T01:00:00.000Z", title: "", asked: [],
      built: [{ kind: "commit", ref: sha.slice(0, 7), what: `commit ${sha.slice(0, 7)}`, at: "2026-11-02T00:30:00.000Z", evidence: [] }], gaps: [], rationale: [], outcomeStatuses: ["superseded"], dropped: {},
      keys: { repo: "example/widgets", branches, prs: [], commits: [], files: [], taskRefs: [], parents: [] } }) as unknown as SessionFacts;

    // 1. A Nov 2 topic commit cherry-picked onto main on Nov 12.
    {
      const { git, commit, seal } = fixture("pick");
      git(["checkout", "-q", "-b", "feat/pick"], "2026-11-02T00:00:00Z");
      const topic = commit("pick.txt", "2026-11-02T00:00:00Z");
      const s = session(topic);
      const before = deriveState([s], seal(), cut);
      expect(before).toMatchObject({ state: "in_progress", basis: "forge" });
      git(["checkout", "-q", "main"], "2026-11-12T00:00:00Z");
      git(["cherry-pick", topic], "2026-11-12T00:00:00Z");
      const later = seal();
      const c = later.commits.find((x) => x.sha === topic)!;
      expect([c.at, c.defaultAt, c.defaultAtBasis, c.onDefaultBranch]).toEqual(["2026-11-02T00:00:00.000Z", "2026-11-12T00:00:00.000Z", "patch", true]);
      expect(deriveState([s], later, cut)).toEqual(before);
      expect(deriveState([s], later, after).state).toBe("shipped");
    }
    // 2. A Nov 2 topic tip merged --no-ff on Nov 12.
    {
      const { git, commit, seal } = fixture("noff");
      git(["checkout", "-q", "-b", "feat/noff"], "2026-11-02T00:00:00Z");
      const topic = commit("noff.txt", "2026-11-02T00:00:00Z");
      const s = session(topic, ["feat/noff"]);
      const before = deriveState([s], seal(), cut);
      expect(before).toMatchObject({ state: "in_progress", basis: "forge" });
      git(["checkout", "-q", "main"], "2026-11-12T00:00:00Z");
      git(["merge", "-q", "--no-ff", "-m", "merge", "feat/noff"], "2026-11-12T00:00:00Z");
      const later = seal();
      expect(later.branches!.find((b) => b.name === "feat/noff")).toMatchObject({ landed: true, landedAt: "2026-11-12T00:00:00.000Z", tipAt: "2026-11-02T00:00:00.000Z" });
      expect(deriveState([s], later, cut)).toEqual(before);
      expect(deriveState([s], later, after).state).toBe("shipped");
    }
    // 3. A Nov 1 main commit reverted on a side branch on Nov 3, the revert merged --no-ff on Nov 12.
    {
      const { git, commit, seal } = fixture("revert");
      const mainWork = commit("work.txt", "2026-11-01T12:00:00Z");
      git(["checkout", "-q", "-b", "fix/revert"], "2026-11-03T00:00:00Z");
      git(["revert", "--no-edit", mainWork], "2026-11-03T00:00:00Z");
      const s = session(mainWork);
      const before = deriveState([s], seal(), cut);
      expect(before).toMatchObject({ state: "shipped", basis: "forge" });
      git(["checkout", "-q", "main"], "2026-11-12T00:00:00Z");
      git(["merge", "-q", "--no-ff", "-m", "merge revert", "fix/revert"], "2026-11-12T00:00:00Z");
      const later = seal();
      expect(later.commits.find((x) => x.sha === mainWork)!.revertedAt).toBe("2026-11-12T00:00:00.000Z");
      expect(deriveState([s], later, cut)).toEqual(before);
      expect(deriveState([s], later, after).state).toBe("regressed");
    }
  });

  test("forge: a tag named like a branch is not ambiguous, and a landing, revert and re-landing replay in order", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const repo = join(tmp, "r10-git");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    const seal = () => forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => []);
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["checkout", "-q", "-b", "topic"], "2026-11-02T00:00:00Z");
    const topic = commit("topic.txt", "2026-11-02T00:00:00Z");
    git(["tag", "topic"], "2026-11-02T00:00:00Z");
    git(["checkout", "-q", "main"], "2026-11-06T00:00:00Z");
    git(["cherry-pick", topic], "2026-11-06T00:00:00Z");
    const firstCopy = git(["rev-parse", "HEAD"], "2026-11-06T00:00:00Z");
    git(["revert", "--no-edit", firstCopy], "2026-11-08T00:00:00Z");
    const s = { source: "claude", sessionId: "s", analyzedAt: "2026-11-02T01:00:00.000Z", startedAt: "2026-11-02T00:00:00.000Z", endedAt: "2026-11-02T01:00:00.000Z", title: "", asked: [],
      built: [{ kind: "commit", ref: topic.slice(0, 7), what: "c", at: "2026-11-02T00:30:00.000Z", evidence: [] }], gaps: [], rationale: [], outcomeStatuses: [], dropped: {},
      keys: { repo: "example/widgets", branches: ["topic"], prs: [], commits: [], files: [], taskRefs: [], parents: [] } } as unknown as SessionFacts;
    // 1. The branch and the tag share a name: the seal does not abort, and the branch is the branch.
    const mid = seal();
    expect(mid.branches!.map((b) => b.name)).toEqual(["topic"]);
    expect(mid.branches![0]).toMatchObject({ landed: true, landedAt: "2026-11-06T00:00:00.000Z", tipAt: "2026-11-02T00:00:00.000Z" });
    const atMid = ["2026-11-07T00:00:00.000Z", "2026-11-09T00:00:00.000Z"].map((cut) => deriveState([s], mid, cut));
    expect(atMid.map((r) => r.state)).toEqual(["shipped", "regressed"]);
    // 2. Re-landed on Nov 12: shipped, regressed, shipped across the three events; earlier cuts unchanged.
    git(["cherry-pick", topic], "2026-11-12T00:00:00Z");
    const later = seal();
    const c = later.commits.find((x) => x.sha === topic)!;
    expect(c.transitions!.map((t) => [t.kind, t.at])).toEqual([["landed", "2026-11-06T00:00:00.000Z"], ["reverted", "2026-11-08T00:00:00.000Z"], ["landed", "2026-11-12T00:00:00.000Z"]]);
    expect(["2026-11-07T00:00:00.000Z", "2026-11-09T00:00:00.000Z"].map((cut) => deriveState([s], later, cut))).toEqual(atMid);
    expect(deriveState([s], later, "2026-11-13T00:00:00.000Z").state).toBe("shipped");
    expect(deriveState([s], later, "2026-11-12T00:00:00.000Z").state).toBe("regressed");
  });

  test("forge: pull requests are listed in full and filtered locally, never through the 1,000-result search", async () => {
    const { prsUpdatedSince } = await import("../backfill/forge.ts");
    const pr = (n: number, updatedAt: string | null) => ({ url: `https://github.com/example/widgets/pull/${n}`, state: "OPEN", createdAt: "2026-01-01T00:00:00Z", updatedAt, mergedAt: null, closedAt: null, headRefName: null });
    const many = Array.from({ length: 1500 }, (_, i) => pr(i, "2026-11-0" + (1 + (i % 9)) + "T00:00:00Z"));
    expect(prsUpdatedSince([...many, pr(9999, "2026-10-01T00:00:00Z"), pr(9998, "bad"), pr(9997, null)], "2026-11-01T00:00:00Z")).toHaveLength(1500);
    expect(() => prsUpdatedSince(many, "2026-11-01T00:00:00Z", 1500)).toThrow(/partial/);
    const src = readFileSync(join(import.meta.dir, "../backfill/forge.ts"), "utf8");
    expect(src).not.toMatch(/"--search"/);
  });

  test("forge history: same-second order, a long history kept whole or refused, first-landing provenance fixed at the first seal", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const fixture = (name: string) => {
      const repo = join(tmp, `r11-${name}`);
      mkdirSync(repo);
      const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
      const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
      git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
      commit("base.txt", "2026-11-01T00:00:00Z");
      git(["checkout", "-q", "-b", "topic"], "2026-11-02T00:00:00Z");
      const topic = commit("topic.txt", "2026-11-02T00:00:00Z");
      git(["checkout", "-q", "main"], "2026-11-02T00:00:00Z");
      const seal = (max?: number) => forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => [], max);
      const s = { source: "claude", sessionId: "s", analyzedAt: "2026-11-02T01:00:00.000Z", startedAt: "2026-11-02T00:00:00.000Z", endedAt: "2026-11-02T01:00:00.000Z", title: "", asked: [],
        built: [{ kind: "commit", ref: topic.slice(0, 7), what: "c", at: "2026-11-02T00:30:00.000Z", evidence: [] }], gaps: [], rationale: [], outcomeStatuses: [], dropped: {},
        keys: { repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] } } as unknown as SessionFacts;
      return { git, topic, seal, s, repo };
    };
    // 1. Revert and re-pick in the same second: the default branch's order decides, and the file is restored.
    {
      const { git, topic, seal, s, repo } = fixture("tie");
      git(["cherry-pick", topic], "2026-11-06T00:00:00Z");
      git(["revert", "--no-edit", "HEAD"], "2026-11-08T00:00:00Z");
      git(["cherry-pick", topic], "2026-11-08T00:00:00Z");
      expect(existsSync(join(repo, "topic.txt"))).toBe(true);
      const f = seal();
      const t = f.commits.find((x) => x.sha === topic)!.transitions!;
      expect(t.map((x) => [x.kind, x.at])).toEqual([["landed", "2026-11-06T00:00:00.000Z"], ["reverted", "2026-11-08T00:00:00.000Z"], ["landed", "2026-11-08T00:00:00.000Z"]]);
      expect(t[1]!.seq! < t[2]!.seq!).toBe(true);
      expect(deriveState([s], f, "2026-11-09T00:00:00.000Z").state).toBe("shipped");
    }
    // 2. Twenty-one alternating transitions on distinct days, ending in a landing: kept whole, and over the bound refused.
    {
      const { git, topic, seal, s, repo } = fixture("long");
      for (let i = 0; i < 21; i++) {
        const day = `2026-11-${String(3 + i).padStart(2, "0")}T00:00:00Z`;
        if (i % 2 === 0) git(["cherry-pick", topic], day); else git(["revert", "--no-edit", "HEAD"], day);
      }
      expect(existsSync(join(repo, "topic.txt"))).toBe(true);
      const f = seal();
      expect(f.commits.find((x) => x.sha === topic)!.transitions).toHaveLength(21);
      expect(deriveState([s], f, "2026-11-25T00:00:00.000Z").state).toBe("shipped");
      expect(deriveState([s], f, "2026-11-23T00:00:00.000Z").state).toBe("regressed");
      expect(() => seal(20)).toThrow(/cannot be kept whole/);
    }
    // 3. A first landing by a copy reads the same before and after a later revert is sealed.
    {
      const { git, topic, seal, s } = fixture("prov");
      git(["cherry-pick", topic], "2026-11-06T00:00:00Z");
      const before = deriveState([s], seal(), "2026-11-07T00:00:00.000Z");
      expect(before.reason).toMatch(/landed as/);
      git(["revert", "--no-edit", "HEAD"], "2026-11-08T00:00:00Z");
      expect(deriveState([s], seal(), "2026-11-07T00:00:00.000Z")).toEqual(before);
    }
  });

  test("forge history: one merge's transitions keep the side branch's order; branch evidence never masks commit order", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const fixture = (name: string) => {
      const repo = join(tmp, `r12-${name}`);
      mkdirSync(repo);
      const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
      const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
      git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
      commit("base.txt", "2026-11-01T00:00:00Z");
      git(["checkout", "-q", "-b", "topic"], "2026-11-02T00:00:00Z");
      const topic = commit("topic.txt", "2026-11-02T00:00:00Z");
      git(["checkout", "-q", "main"], "2026-11-02T00:00:00Z");
      const seal = () => forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => []);
      const s = (branches: string[] = []) => ({ source: "claude", sessionId: "s", analyzedAt: "2026-11-02T01:00:00.000Z", startedAt: "2026-11-02T00:00:00.000Z", endedAt: "2026-11-02T01:00:00.000Z", title: "", asked: [],
        built: [{ kind: "commit", ref: topic.slice(0, 7), what: "c", at: "2026-11-02T00:30:00.000Z", evidence: [] }], gaps: [], rationale: [], outcomeStatuses: [], dropped: {},
        keys: { repo: "example/widgets", branches, prs: [], commits: [], files: [], taskRefs: [], parents: [] } }) as unknown as SessionFacts;
      return { git, topic, seal, s, repo };
    };
    const cut = "2026-11-13T00:00:00.000Z";
    // 1. Picked and reverted on a side branch, merged --no-ff on Nov 12: the file is absent, and the replay says so.
    for (const repick of [false, true]) {
      const { git, topic, seal, s, repo } = fixture(repick ? "side-repick" : "side");
      git(["checkout", "-q", "-b", "side"], "2026-11-05T00:00:00Z");
      git(["cherry-pick", topic], "2026-11-06T00:00:00Z");
      git(["revert", "--no-edit", "HEAD"], "2026-11-07T00:00:00Z");
      if (repick) git(["cherry-pick", topic], "2026-11-08T00:00:00Z");
      git(["checkout", "-q", "main"], "2026-11-12T00:00:00Z");
      git(["merge", "-q", "--no-ff", "-m", "merge side", "side"], "2026-11-12T00:00:00Z");
      expect(existsSync(join(repo, "topic.txt"))).toBe(repick);
      const f = seal();
      const t = f.commits.find((x) => x.sha === topic)!.transitions!;
      expect(t.every((x) => x.at === "2026-11-12T00:00:00.000Z" && x.seq !== undefined)).toBe(true);
      expect(deriveState([s()], f, cut).state).toBe(repick ? "shipped" : "regressed");
    }
    // 2. Same-second pick, revert and re-pick on main: adding the topic branch as evidence keeps the commit order.
    {
      const { git, topic, seal, s, repo } = fixture("mask");
      git(["cherry-pick", topic], "2026-11-06T00:00:00Z");
      git(["revert", "--no-edit", "HEAD"], "2026-11-06T00:00:00Z");
      git(["cherry-pick", topic], "2026-11-06T00:00:00Z");
      expect(existsSync(join(repo, "topic.txt"))).toBe(true);
      const f = seal();
      expect(f.branches!.find((b) => b.name === "topic")!.landedSeq).toBeDefined();
      expect(deriveState([s()], f, cut).state).toBe("shipped");
      expect(deriveState([s(["topic"])], f, cut).state).toBe("shipped");
    }
  });

  test("forge history: a branch whose tip is the revert is the revert; an earlier unordered step never discards later step order", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const fixture = (name: string) => {
      const repo = join(tmp, `r13-${name}`);
      mkdirSync(repo);
      const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
      const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
      git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
      commit("base.txt", "2026-11-01T00:00:00Z");
      git(["checkout", "-q", "-b", "topic"], "2026-11-02T00:00:00Z");
      const topic = commit("topic.txt", "2026-11-02T00:00:00Z");
      git(["checkout", "-q", "main"], "2026-11-02T00:00:00Z");
      const seal = () => forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => []);
      const s = (branches: string[] = []) => ({ source: "claude", sessionId: "s", analyzedAt: "2026-11-02T01:00:00.000Z", startedAt: "2026-11-02T00:00:00.000Z", endedAt: "2026-11-02T01:00:00.000Z", title: "", asked: [],
        built: [{ kind: "commit", ref: topic.slice(0, 7), what: "c", at: "2026-11-02T00:30:00.000Z", evidence: [] }], gaps: [], rationale: [], outcomeStatuses: [], dropped: {},
        keys: { repo: "example/widgets", branches, prs: [], commits: [], files: [], taskRefs: [], parents: [] } }) as unknown as SessionFacts;
      return { git, topic, seal, s, repo };
    };
    const cut = "2026-11-13T00:00:00.000Z";
    // 1. Picked onto side, reverted at side's tip, merged --no-ff: with or without side as evidence, regressed.
    {
      const { git, topic, seal, s, repo } = fixture("tip-revert");
      git(["checkout", "-q", "-b", "side"], "2026-11-05T00:00:00Z");
      git(["cherry-pick", topic], "2026-11-06T00:00:00Z");
      git(["revert", "--no-edit", "HEAD"], "2026-11-07T00:00:00Z");
      git(["checkout", "-q", "main"], "2026-11-12T00:00:00Z");
      git(["merge", "-q", "--no-ff", "-m", "merge side", "side"], "2026-11-12T00:00:00Z");
      expect(existsSync(join(repo, "topic.txt"))).toBe(false);
      const f = seal();
      expect(deriveState([s()], f, cut).state).toBe("regressed");
      expect(deriveState([s(["side"])], f, cut).state).toBe("regressed");
    }
    // 2. Parallel left/right picks merged together then to main, then revert left and re-pick, all in one second.
    {
      const { git, topic, seal, s, repo } = fixture("parallel");
      const T = "2026-11-06T00:00:00Z";
      git(["checkout", "-q", "-b", "left"], T); git(["cherry-pick", topic], T); const left = git(["rev-parse", "HEAD"], T);
      git(["checkout", "-q", "main"], T); git(["checkout", "-q", "-b", "right"], T);
      writeFileSync(join(repo, "right.txt"), "r"); git(["add", "right.txt"], T); git(["commit", "-q", "-m", "right"], T);
      git(["cherry-pick", topic], T);
      expect(git(["rev-parse", "HEAD"], T)).not.toBe(left);
      git(["merge", "-q", "--no-ff", "-m", "merge left", "left"], T);
      git(["checkout", "-q", "main"], T);
      git(["merge", "-q", "--no-ff", "-m", "merge right", "right"], T);
      git(["revert", "--no-edit", left], T);
      git(["cherry-pick", topic], T);
      expect(existsSync(join(repo, "topic.txt"))).toBe(true);
      const f = seal();
      const t = f.commits.find((x) => x.sha === topic)!.transitions!;
      expect(t.filter((x) => x.unorderedWith?.length).length).toBe(2);
      expect(deriveState([s()], f, cut).state).toBe("shipped");
    }
  });

  test("forge history: unordered is pairwise, so a re-pick both parallel copies precede still decides", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const repo = join(tmp, "r14-git");
    mkdirSync(repo);
    const T = "2026-11-06T00:00:00Z";
    const git = (args: string[], date = T) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["checkout", "-q", "-b", "topic"], "2026-11-02T00:00:00Z");
    const topic = commit("topic.txt", "2026-11-02T00:00:00Z");
    git(["checkout", "-q", "main"]);
    git(["checkout", "-q", "-b", "left"]); git(["cherry-pick", topic]); const left = git(["rev-parse", "HEAD"]);
    git(["checkout", "-q", "main"]); git(["checkout", "-q", "-b", "right"]);
    commit("right.txt", T);
    git(["cherry-pick", topic]);
    // On right: merge left, revert left's copy, re-pick topic; then merge right into main in one step.
    git(["merge", "-q", "--no-ff", "-m", "merge left", "left"]);
    git(["revert", "--no-edit", left]);
    git(["cherry-pick", topic]);
    git(["checkout", "-q", "main"]);
    git(["merge", "-q", "--no-ff", "-m", "merge right", "right"], "2026-11-12T00:00:00Z");
    expect(existsSync(join(repo, "topic.txt"))).toBe(true);
    const f = forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => []);
    const t = f.commits.find((x) => x.sha === topic)!.transitions!;
    expect(t.map((x) => x.kind)).toEqual(["landed", "landed", "reverted", "landed"]);
    expect(t.filter((x) => x.unorderedWith?.length).length).toBe(2);
    const s = { source: "claude", sessionId: "s", analyzedAt: "2026-11-02T01:00:00.000Z", startedAt: "2026-11-02T00:00:00.000Z", endedAt: "2026-11-02T01:00:00.000Z", title: "", asked: [],
      built: [{ kind: "commit", ref: topic.slice(0, 7), what: "c", at: "2026-11-02T00:30:00.000Z", evidence: [] }], gaps: [], rationale: [], outcomeStatuses: [], dropped: {},
      keys: { repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] } } as unknown as SessionFacts;
    expect(deriveState([s], f, "2026-11-13T00:00:00.000Z").state).toBe("shipped");
    expect(deriveState([{ ...s, keys: { ...s.keys, branches: ["right"] } }], f, "2026-11-13T00:00:00.000Z").state).toBe("shipped");
  });

  test("forge history: a seal from the previous encoding (unordered: true) still parses and replays conservatively", async () => {
    const { parseForge } = await import("../bench/corpus.ts");
    const topic = "a".repeat(40), l = "b".repeat(40), r = "c".repeat(40), rev = "d".repeat(40);
    const at = "2026-11-06T00:00:00.000Z";
    // As 7ccff634 wrote it: two parallel copies in step 1 flagged unordered, with a revert of one between them.
    const legacy = JSON.parse(JSON.stringify({ prs: [], flags: [], commits: [{ sha: topic, at: "2026-11-02T00:00:00.000Z", onDefaultBranch: true, defaultAt: at, defaultAtBasis: "patch", revertedBy: rev, revertedAt: at,
      transitions: [{ at, kind: "landed", by: l, seq: 2, step: 1, unordered: true }, { at, kind: "reverted", by: rev, seq: 3, step: 1 }, { at, kind: "landed", by: r, seq: 4, step: 1, unordered: true }] }] }));
    const f = parseForge(legacy);
    const s = { source: "claude", sessionId: "s", analyzedAt: "2026-11-02T01:00:00.000Z", startedAt: "2026-11-02T00:00:00.000Z", endedAt: "2026-11-02T01:00:00.000Z", title: "", asked: [],
      built: [{ kind: "commit", ref: topic.slice(0, 7), what: "c", at: "2026-11-02T00:30:00.000Z", evidence: [] }], gaps: [], rationale: [], outcomeStatuses: [], dropped: {},
      keys: { repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] } } as unknown as SessionFacts;
    // The latest landing is unordered within its step, so the same-instant revert reads conservatively: regressed.
    expect(deriveState([s], f, "2026-11-07T00:00:00.000Z").state).toBe("regressed");
    // The flag is what makes it conservative: the same positions without it order the re-landing last (shipped).
    const plain = parseForge(JSON.parse(JSON.stringify(legacy).replaceAll(',"unordered":true', "")));
    expect(deriveState([s], plain, "2026-11-07T00:00:00.000Z").state).toBe("shipped");
    // And a flag of another value is still refused.
    expect(() => parseForge(JSON.parse(JSON.stringify(legacy).replace('"unordered":true', '"unordered":false')))).toThrow(/bad commit/);
  });

  test("seal: the window is the root session's own canonical events, never a sample, a related session or the directory", async () => {
    const { outsideWindow } = await import("../backfill/cli.ts");
    const { rootEventCount } = await import("../backfill/artifacts.ts");
    const since = "2026-11-01T00:00:00Z", until = "2026-11-26T00:00:00Z";
    const ev = (at: unknown, session_id = "root") => ({ table: "convergence_events", row: { event_id: `e${String(at)}`, ts: at, session_id } });
    const count = (...rows: ReturnType<typeof ev>[]) => rootEventCount(rows, "root", since, until);
    // Re-delivered in November, events from October: outside.
    expect(outsideWindow(count(ev("2026-10-11T18:31:43Z"), ev("2026-10-11T20:14:55Z")), since, until)).toBe("events_outside_window");
    // A long session that reaches into the window: inside. Exactly at since is inside, exactly at until outside.
    expect(outsideWindow(count(ev("2026-10-20T00:00:00Z"), ev("2026-11-02T00:00:00Z")), since, until)).toBeNull();
    expect(outsideWindow(count(ev("2026-11-01T00:00:00.000Z")), since, until)).toBeNull();
    expect(outsideWindow(count(ev("2026-11-26T00:00:00Z")), since, until)).toBe("events_outside_window");
    // A related (child) session's event inside the window never admits the root, whose own events are all outside.
    const child = count(ev("2026-10-01T00:00:00Z"), ev("2026-11-10T00:00:00Z", "child"));
    expect(child).toMatchObject({ events: 1, inWindow: 0 });
    expect(outsideWindow(child, since, until)).toBe("events_outside_window");
    // Only the root's event rows count: a catalog or directory row (re-upload times), a marker, or an event row
    // without a session id never does.
    const other = rootEventCount([{ table: "session_catalog", row: { session_id: "root", ts: "2026-11-10T00:00:00Z" } }, { table: "session_markers", row: { session_id: "root", ts: "2026-11-10T00:00:00Z" } },
      { table: "convergence_events", row: { ts: "2026-11-10T00:00:00Z" } }, ev("2026-10-01T00:00:00Z")], "root", since, until);
    expect(other).toMatchObject({ events: 1, inWindow: 0 });
    // The count is every root event, not the analysis's bounded sample: the one in-window event among 500 outside it
    // admits the session (a sampler capped below 501 events could omit it).
    const many = count(...Array.from({ length: 500 }, (_, i) => ev(new Date(Date.parse("2026-10-01T00:00:00Z") + i * 60_000).toISOString())), ev("2026-11-20T00:00:00Z"));
    expect(many).toMatchObject({ events: 501, inWindow: 1 });
    expect(outsideWindow(many, since, until)).toBeNull();
    // No usable time at all (missing, impossible dates): not admitted, and said why.
    expect(outsideWindow(count(ev(null), ev("2026-11-31T00:00:00Z")), since, until)).toBe("no_event_times");
    // A session without a count (no artifacts row, or harvested before it existed) is never admitted.
    expect(outsideWindow(undefined, since, until)).toBe("no_root_event_count");
    // A count for another window, or a malformed one, is refused rather than read.
    expect(() => outsideWindow(rootEventCount([ev("2026-11-10T00:00:00Z")], "root", "2026-10-01T00:00:00Z", until), since, until)).toThrow(/another window/);
    expect(() => outsideWindow({ basis: "root-events-v2", since: "2026-11-01T00:00:00.000Z", until: "2026-11-26T00:00:00.000Z", events: 1, inWindow: 2, undated: 0 }, since, until)).toThrow(/malformed/);
    // A subagent's event is stored under the root's session id with its own subagent_id: it is the subagent's
    // session (the analysis's evidenceSessionId), so a subagent-only in-window event never admits the root.
    const sub = rootEventCount([ev("2026-10-01T00:00:00Z"), { table: "convergence_events", row: { ts: "2026-11-10T00:00:00Z", session_id: "root", subagent_id: "agent-7" } }], "root", since, until);
    expect(sub).toMatchObject({ events: 1, inWindow: 0 });
    expect(outsideWindow(sub, since, until)).toBe("events_outside_window");
    // A null or empty subagent id is the root's own event.
    expect(rootEventCount([{ table: "convergence_events", row: { ts: "2026-11-10T00:00:00Z", session_id: "root", subagent_id: null } }, { table: "convergence_events", row: { ts: "2026-11-11T00:00:00Z", session_id: "root", subagent_id: "" } }], "root", since, until)).toMatchObject({ inWindow: 2 });
    // A count from before this rule (no basis, or another basis) is stale: seal does not read it, and `artifacts`
    // collects the session again.
    const { hasRootEvents } = await import("../backfill/artifacts.ts");
    const { basis: _b, ...legacy } = count(ev("2026-11-10T00:00:00Z"));
    expect(outsideWindow(legacy, since, until)).toBe("no_root_event_count");
    expect(outsideWindow({ ...legacy, basis: "root-events-v1" }, since, until)).toBe("no_root_event_count");
    expect(hasRootEvents({ artifacts: {} }, since, until)).toBe(false);
    expect(hasRootEvents({ rootEvents: legacy }, since, until)).toBe(false);
    expect(hasRootEvents({ rootEvents: count(ev("2026-11-10T00:00:00Z")) }, "2026-10-01T00:00:00Z", until)).toBe(false);
    expect(hasRootEvents({ rootEvents: count(ev("2026-11-10T00:00:00Z")) }, since, until)).toBe(true);
  });

  describe("analyse: membership is decided on the exact snapshot the model receives", () => {
    const since = "2026-11-01T00:00:00.000Z", until = "2026-12-01T00:00:00.000Z";
    const dirRow = (sessionId: string, at: string) => ({ harness: "claude", sessionId, createdAt: at, lastActivityAt: at, projectId: null,
      gitRepo: "https://github.com/example/widgets", gitBranch: null, taskTitle: null, parentSessionIds: [], userIds: [], eventCount: 2 });
    const snapOf = (id: string, ...ts: string[]) => ({ exists: true, rows: ts.map((t, i) => ({ table: "convergence_events", row: { event_id: `${id}-${i}`, ts: t, session_id: id } })) });
    let n = 0;
    const collection = async (locate: string[] = []) => {
      const out = PrivateDir.open(join(tmp, `analyse-${n++}`));
      const scope = bindScope(out, { orgId: "o", workspaceId: "w", repos: ["example/widgets"], since, until, deleteBy: "2026-12-20T00:00:00.000Z" }, new Date("2026-11-27T00:00:00Z"));
      for (const id of locate) out.append("locate.jsonl", `${JSON.stringify({ scope: scope.id, harness: "claude", sessionId: id, status: "ok", repo: "example/widgets", branch: null })}\n`);
      return { out, scope };
    };
    // Records every provider call with the snapshot it was given.
    const fake = (snapshots: (id: string, call: number) => unknown) => {
      const reads: Record<string, number> = {}, sent: Array<{ id: string; pinned: unknown }> = [];
      return { reads, sent, source: {
        snapshot: async (_h: string, id: string) => snapshots(id, (reads[id] = (reads[id] ?? 0) + 1)) as never,
        analyze: async (_h: string, id: string, _o: unknown, pinned: unknown) => { sent.push({ id, pinned }); return { snapshot: { evidence: { references: [] } }, inputTokens: 1, outputTokens: 1 }; },
      } };
    };

    test("--max 1: a December-only session takes no slot and gets no provider call; a re-upload with a November root event takes it (both entry paths)", async () => {
      const { analyseCandidates, runAnalyse } = await import("../backfill/cli.ts");
      const directory = [dirRow("dec-only", "2026-12-02T00:00:00.000Z"), dirRow("reupload", "2026-12-03T00:00:00.000Z")];
      const snaps: Record<string, unknown> = { "dec-only": snapOf("dec-only", "2026-12-02T00:00:00.000Z"), reupload: snapOf("reupload", "2026-11-10T00:00:00.000Z", "2026-12-03T00:00:00.000Z") };
      for (const fromLocate of [true, false]) {
        const { out, scope } = await collection(fromLocate ? ["dec-only", "reupload"] : []);
        const f = fake((id) => snaps[id]);
        const rows = await analyseCandidates(out, scope, fromLocate, async function* () { yield* directory; });
        expect(rows.map((r) => r.sessionId)).toEqual(["dec-only", "reupload"]);
        const res = await runAnalyse(out, scope, f.source, rows, { max: 1, concurrency: 1 });
        expect(f.sent.map((c) => c.id)).toEqual(["reupload"]);
        // The provider gets the very snapshot membership was decided on, and seal reads that decision's count.
        expect(f.sent[0]!.pinned).toBe(snaps.reupload);
        expect(res).toMatchObject({ done: 1, failed: 0, outsideWindow: { events_outside_window: 1 } });
        expect(JSON.parse(out.child("artifacts").read(fileNameOf("claude", "reupload"))).rootEvents).toMatchObject({ inWindow: 1, events: 2 });
      }
    });

    test("a replacement that loses the November event is never sent: cached count or not", async () => {
      const { runAnalyse } = await import("../backfill/cli.ts");
      const { rootEventCount } = await import("../backfill/artifacts.ts");
      const row = dirRow("s", "2026-12-03T00:00:00.000Z");
      const before = snapOf("s", "2026-11-10T00:00:00.000Z"), after = snapOf("s", "2026-12-03T00:00:00.000Z");
      // Cached: an earlier run recorded an in-window count; the session was replaced since. The count is not trusted.
      const cached = await collection();
      cached.out.child("artifacts").write(fileNameOf("claude", "s"), JSON.stringify({ scope: cached.scope.id, harness: "claude", sessionId: "s", artifacts: {}, rootEvents: rootEventCount(before.rows, "s", since, until) }));
      const c = fake(() => after);
      expect(await runAnalyse(cached.out, cached.scope, c.source, [row], { concurrency: 1 })).toMatchObject({ done: 0, outsideWindow: { events_outside_window: 1 } });
      expect(c.sent).toEqual([]);
      // Uncached: the session is replaced right after the read membership was decided on. One read only, and the
      // provider gets that read (with the November event), never the replacement.
      const fresh = await collection();
      const u = fake((_id, call) => (call === 1 ? before : after));
      await runAnalyse(fresh.out, fresh.scope, u.source, [row], { concurrency: 1 });
      expect(u.reads).toEqual({ s: 1 });
      expect(u.sent.map((x) => x.pinned)).toEqual([before]);
      // And a replacement that is ineligible from the first read is never sent at all.
      const gone = await collection();
      const g = fake(() => after);
      await runAnalyse(gone.out, gone.scope, g.source, [row], { concurrency: 1 });
      expect(g.sent).toEqual([]);
    });

    test("--max slots go in candidate order, whatever order concurrent snapshot reads finish in", async () => {
      const { runAnalyse } = await import("../backfill/cli.ts");
      const rows = ["older", "middle", "newer"].map((id, i) => dirRow(id, `2026-11-0${i + 2}T00:00:00.000Z`));
      const snaps: Record<string, unknown> = Object.fromEntries(rows.map((r) => [r.sessionId, snapOf(r.sessionId, "2026-11-10T00:00:00.000Z")]));
      const run = async (delays: Record<string, number>, max: number, concurrency: number) => {
        const { out, scope } = await collection();
        const sent: Array<{ id: string; pinned: unknown }> = [];
        const source = {
          snapshot: async (_h: string, id: string) => { await new Promise((r) => setTimeout(r, delays[id] ?? 0)); return snaps[id] as never; },
          analyze: async (_h: string, id: string, _o: unknown, pinned: unknown) => { sent.push({ id, pinned }); return { snapshot: { evidence: { references: [] } }, inputTokens: 1, outputTokens: 1 }; },
        };
        await runAnalyse(out, scope, source, rows, { max, concurrency });
        return sent;
      };
      // Two eligible candidates, --max 1, --concurrency 2: the older is chosen whether its read is slow or fast.
      for (const delays of [{ older: 30, middle: 0 }, { older: 0, middle: 30 }]) {
        const sent = await run(delays, 1, 2);
        expect(sent.map((c) => c.id)).toEqual(["older"]);
        expect(sent[0]!.pinned).toBe(snaps.older);
      }
      // Three candidates, --max 2, --concurrency 3, every delay order: always the two oldest, each with its own snapshot.
      for (const delays of [{ older: 30, middle: 20, newer: 0 }, { older: 0, middle: 30, newer: 10 }, { older: 20, middle: 0, newer: 30 }]) {
        const sent = await run(delays, 2, 3);
        expect(sent.map((c) => c.id).sort()).toEqual(["middle", "older"]);
        for (const c of sent) expect(c.pinned).toBe(snaps[c.id]);
      }
    });

    test("the analysis serves only the pinned snapshot, for the checked harness", async () => {
      const { pinnedEvidence } = await import("../backfill/source.ts");
      const pinned = snapOf("s", "2026-11-10T00:00:00.000Z") as never;
      const scope = { orgId: "o", workspaceId: "w", sessionId: "s" } as never;
      const ev = (live: string[]) => pinnedEvidence({ harnesses: async () => live }, "claude", "s", pinned);
      expect(await ev(["claude"]).harnesses(scope)).toEqual(["claude"]);
      expect(await ev(["claude"]).snapshot({ ...(scope as object), source: "claude" } as never)).toBe(pinned);
      // Another harness, a collision, another identity: refused before any model call.
      await expect(ev(["codex"]).harnesses(scope)).rejects.toThrow(/not the checked one/);
      await expect(ev(["claude", "codex"]).harnesses(scope)).rejects.toThrow(/not the checked one/);
      await expect(ev(["claude"]).snapshot({ ...(scope as object), source: "codex" } as never)).rejects.toThrow(/only the checked snapshot/);
      await expect(ev(["claude"]).snapshot({ orgId: "o", workspaceId: "w", sessionId: "other", source: "claude" } as never)).rejects.toThrow(/only the checked snapshot/);
    });

    test("an unreadable snapshot is a failure that stays retryable; invalid concurrency is refused before any work", async () => {
      const { runAnalyse, main } = await import("../backfill/cli.ts");
      const { out, scope } = await collection();
      const row = dirRow("s", "2026-11-10T00:00:00.000Z");
      const down = { snapshot: async () => { throw new Error("outage"); }, analyze: async () => { throw new Error("never called"); } };
      const res = await runAnalyse(out, scope, down as never, [row], { concurrency: 1 });
      // Counted as a failure (the CLI exits nonzero on any failure), with no session row, so a rerun retries it.
      expect(res).toMatchObject({ done: 0, failed: 1 });
      expect(out.child("sessions").has(fileNameOf("claude", "s"))).toBe(false);
      const up = fake(() => snapOf("s", "2026-11-10T00:00:00.000Z"));
      expect(await runAnalyse(out, scope, up.source, [row], { concurrency: 1 })).toMatchObject({ done: 1, failed: 0 });
      // Non-positive or non-integral concurrency: refused before any snapshot read.
      const never = fake(() => { throw new Error("read"); });
      for (const c of [0, -1, 1.5]) await expect(runAnalyse(out, scope, never.source, [row], { concurrency: c })).rejects.toThrow(/--concurrency/);
      expect(never.reads).toEqual({});
      // And by the CLI, before it opens anything or reads its environment.
      for (const c of ["0", "-1", "1.5", "two"]) await expect(main(["analyse", `--concurrency=${c}`])).rejects.toThrow(/--concurrency must be a positive integer/);
    });
  });

  test("artifacts covers both collection paths: located sessions and sessions analysed straight from the directory", async () => {
    const { artifactTargets, fileName } = await import("../backfill/cli.ts");
    const rowOf = (source: string, sessionId: string, scope = "S", repo: string | null = "https://github.com/example/widgets") =>
      [fileName({ harness: source, sessionId }), JSON.stringify({ scope, source, sessionId, context: { repo, branch: null } })] as const;
    const dirOf = (...rows: Array<readonly [string, string]>) => { const m = new Map(rows); return { list: () => [...m.keys()], read: (f: string) => m.get(f)! }; };
    const located = [{ harness: "claude", sessionId: "a", repo: "example/widgets" }];
    // b was analysed without locate (direct `analyse`): it is collected too, with its row's own repository.
    const t = artifactTargets(located, dirOf(rowOf("claude", "a"), rowOf("codex", "b")), "S");
    expect(t).toEqual([{ harness: "claude", sessionId: "a", repo: "example/widgets" }, { harness: "codex", sessionId: "b", repo: "example/widgets" }]);
    // A row of another scope, or under a name not its own, is refused (as seal refuses it).
    expect(() => artifactTargets([], dirOf(rowOf("codex", "b", "OTHER")), "S")).toThrow(/not collected under this scope/);
    expect(() => artifactTargets([], dirOf([rowOf("codex", "b")[0], JSON.stringify({ scope: "S", source: "codex", sessionId: "c" })]), "S")).toThrow(/not collected under this scope/);
  });

  test("directory candidates have no upper bound: a re-upload after the window is still a candidate", async () => {
    const { directoryRows, DIRECTORY_SQL } = await import("../backfill/source.ts");
    // created_at and last_activity_at both moved past the window's end by a re-upload: the query must not bound
    // either at `until`, or the session would be dropped before seal could read its own (in-window) events.
    expect(DIRECTORY_SQL).not.toMatch(/p_first_ts_before|p_last_ts_before/u);
    expect(DIRECTORY_SQL).toMatch(/p_last_ts_after => \$2/u);
    const seen: unknown[][] = [];
    const reUploaded = { harness: "claude", session_id: "s1", created_at: "2026-11-27T00:00:00Z", last_activity_at: "2026-11-27T01:00:00Z", project_id: null, git_repo: null, git_branch: null, task_title: null, parent_session_ids: [], user_ids: [], event_count: 3 };
    const run = (async (_o: string, _w: string, work: (q: { query: (sql: string, params: unknown[]) => Promise<{ rows: unknown[] }> }) => Promise<unknown>) =>
      work({ query: async (_sql, params) => { seen.push(params); return { rows: [reUploaded] }; } })) as never;
    const rows = [];
    for await (const r of directoryRows(run, { orgId: "o", workspaceId: "w" } as never, "2026-11-01T00:00:00Z")) rows.push(r);
    expect(rows.map((r) => r.sessionId)).toEqual(["s1"]);
    expect(seen[0]).toEqual(["w", "2026-11-01T00:00:00Z", null, null, null]);
  });
});

describe("pull request linking", () => {
  const T = (d: string) => `2026-11-${d}.000Z`;
  const sess = (over: Partial<SessionFacts> = {}) => ({ source: "claude", sessionId: "s", analyzedAt: T("02T01:00:00"), startedAt: T("02T00:00:00"), endedAt: T("02T01:00:00"), title: "", asked: [], built: [], gaps: [], rationale: [],
    outcomeStatuses: [], dropped: {}, keys: { repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [] }, ...over }) as SessionFacts;
  const keys = (over: Partial<SessionFacts["keys"]>) => ({ repo: "example/widgets", branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [], ...over });

  test("forge: a PR into a trunk lands when the train brings it onto main; one not yet promoted has no landing", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-train");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["branch", "trunk"], "2026-11-01T00:00:00Z");
    git(["switch", "-q", "-c", "fix/a", "trunk"], "2026-11-02T00:00:00Z");
    const a = commit("a.txt", "2026-11-02T00:00:00Z");
    git(["switch", "-q", "trunk"], "2026-11-03T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge pull request #1", "fix/a"], "2026-11-03T00:00:00Z");
    const mergeA = git(["rev-parse", "HEAD"], "2026-11-03T00:00:00Z");
    git(["switch", "-q", "main"], "2026-11-04T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge train: promote", "trunk"], "2026-11-04T00:00:00Z");
    git(["switch", "-q", "-c", "fix/b", "trunk"], "2026-11-04T12:00:00Z");
    const b = commit("b.txt", "2026-11-04T12:00:00Z");
    git(["switch", "-q", "trunk"], "2026-11-05T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge pull request #2", "fix/b"], "2026-11-05T00:00:00Z");
    const mergeB = git(["rev-parse", "HEAD"], "2026-11-05T00:00:00Z");
    git(["switch", "-q", "-c", "fix/c", "trunk"], "2026-11-06T00:00:00Z");
    const c = commit("c.txt", "2026-11-06T00:00:00Z");
    git(["switch", "-q", "main"], "2026-11-06T00:00:00Z");
    git(["branch", "-q", "-D", "fix/a", "fix/b", "fix/c"], "2026-11-06T00:00:00Z"); // head branches deleted on merge
    const listed = [
      { url: "https://github.com/example/widgets/pull/1", state: "MERGED", createdAt: "2026-11-02T01:00:00Z", updatedAt: "2026-11-03T00:00:00Z", mergedAt: "2026-11-03T00:00:00Z", closedAt: "2026-11-03T00:00:00Z", headRefName: "fix/a", baseRefName: "trunk", mergeCommit: { oid: mergeA }, headRefOid: a, isCrossRepository: false },
      { url: "https://github.com/example/widgets/pull/2", state: "MERGED", createdAt: "2026-11-04T13:00:00Z", updatedAt: "2026-11-05T00:00:00Z", mergedAt: "2026-11-05T00:00:00Z", closedAt: "2026-11-05T00:00:00Z", headRefName: "fix/b", baseRefName: "trunk", mergeCommit: { oid: mergeB }, headRefOid: b, isCrossRepository: false },
      { url: "https://github.com/example/widgets/pull/3", state: "OPEN", createdAt: "2026-11-06T01:00:00Z", updatedAt: "2026-11-06T01:00:00Z", mergedAt: null, closedAt: null, headRefName: "fix/c", baseRefName: "trunk", mergeCommit: null, headRefOid: c, isCrossRepository: false },
      // Merged, but the mirror does not hold its merge commit: unknown (no landedAt), never a claimed absence.
      { url: "https://github.com/example/widgets/pull/4", state: "MERGED", createdAt: "2026-11-06T01:00:00Z", updatedAt: "2026-11-06T02:00:00Z", mergedAt: "2026-11-06T02:00:00Z", closedAt: null, headRefName: "fix/d", baseRefName: "main", mergeCommit: { oid: "f".repeat(40) }, headRefOid: "e".repeat(40), isCrossRepository: false },
      // The same into trunk: its promotion to main is not known at all.
      { url: "https://github.com/example/widgets/pull/5", state: "MERGED", createdAt: "2026-11-06T01:00:00Z", updatedAt: "2026-11-06T02:00:00Z", mergedAt: "2026-11-06T02:00:00Z", closedAt: null, headRefName: "fix/e", baseRefName: "trunk", mergeCommit: { oid: "d".repeat(40) }, headRefOid: "e".repeat(40), isCrossRepository: false },
    ];
    const f = forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => listed);
    const pr = (n: number) => f.prs.find((p) => p.ref.endsWith(`/pull/${n}`))!;
    expect(pr(1)).toMatchObject({ base: "trunk", mergeCommit: mergeA, landedAt: T("04T00:00:00"), commits: [a] });
    // The head's repository: same (isCrossRepository false), a fork (true), unknown (gh omitted the field).
    expect(pr(1).headSameRepo).toBe(true);
    const legacy = forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => [{ ...listed[0]!, isCrossRepository: undefined }]);
    expect(legacy.prs[0]!.headSameRepo).toBeUndefined();
    const forked = forgeFacts("example/widgets", repo, "2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => [{ ...listed[0]!, isCrossRepository: true }]);
    expect(forked.prs[0]!.headSameRepo).toBe(false);
    expect(pr(2)).toMatchObject({ base: "trunk", mergeCommit: mergeB, landedAt: null, commits: [b] });
    // An unmerged PR's final commit list is not dated: none is recorded.
    expect(pr(3).commits).toBeUndefined();
    expect(pr(3).landedAt).toBeUndefined();
    expect(pr(4).landedAt).toBeUndefined();
    expect(pr(4).mergeCommit).toBeUndefined();

    // A session on fix/a (its branch only: no PR URL, the branch is gone) is shipped once the train landed it.
    const onA = sess({ keys: keys({ branches: ["fix/a"] }) });
    expect(deriveState([onA], f, T("10T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    expect(deriveState([onA], f, T("10T00:00:00")).reason).toContain("into trunk, on main");
    // Merged into trunk on Nov 3, on main only from Nov 4: in progress in between, never shipped early.
    expect(deriveState([onA], f, T("03T12:00:00"))).toMatchObject({ state: "in_progress", reason: expect.stringContaining("not yet on main") });
    // fix/b never reached main: in progress, and not abandoned however long the session has been quiet.
    const onB = sess({ startedAt: T("04T12:00:00"), endedAt: T("04T13:00:00"), keys: keys({ branches: ["fix/b"] }) });
    expect(deriveState([onB], f, T("29T00:00:00"))).toMatchObject({ state: "in_progress", basis: "forge" });
    // A session's own commit finds a PR only through a merge known before the cut (its list is fixed then). The open
    // PR holding c can gain or lose commits after any cut: it never links the session.
    const built = (sha: string, at: string) => [{ id: "x", kind: "commit" as const, what: "commit", ref: sha.slice(0, 9), at, session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] }];
    const withC = sess({ startedAt: T("06T00:00:00"), endedAt: T("06T01:00:00"), built: built(c, T("06T00:30:00")) });
    expect(deriveState([withC], f, T("10T00:00:00")).basis).toBe("analysis");
    // b is in PR #2, opened Nov 4 13:00 and merged Nov 5: at a cut between, the merge is not yet known, so no link;
    // after it, the PR links (merged into trunk, never promoted: in progress).
    const withB = sess({ startedAt: T("04T12:00:00"), endedAt: T("04T12:30:00"), built: built(b, T("04T12:10:00")) });
    // (b itself is a forge commit, so the basis is the forge either way; the PR's merge is what the cut withholds.)
    expect(deriveState([withB], f, T("04T18:00:00"))).toMatchObject({ state: "in_progress", reason: "commits or an open pull request, not merged" });
    expect(deriveState([withB], f, T("10T00:00:00"))).toMatchObject({ state: "in_progress", basis: "forge", reason: expect.stringContaining("not yet on main") });
    // A PR only mentioned (a link key) is never the feature's.
    const mention = sess({ keys: keys({ prs: ["https://github.com/example/widgets/pull/1"] }), built: [{ id: "y", kind: "claim", what: "reviewed", ref: null, at: T("02T00:30:00"), session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] }] });
    expect(deriveState([mention], f, T("10T00:00:00")).basis).toBe("analysis");

    // Merged into main with no merge commit in the mirror: merging into main is the landing, at mergedAt.
    const onD = sess({ startedAt: T("06T00:00:00"), endedAt: T("06T01:00:00"), keys: keys({ branches: ["fix/d"] }) });
    expect(deriveState([onD], f, T("10T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    // Merged into trunk with no merge commit in the mirror: the trunk merge is not a shipment, at any later cut.
    expect(pr(5).landedAt).toBeUndefined();
    const onE = sess({ startedAt: T("06T00:00:00"), endedAt: T("06T01:00:00"), keys: keys({ branches: ["fix/e"] }) });
    expect(deriveState([onE], f, T("29T00:00:00"))).toMatchObject({ state: "in_progress", basis: "forge", reason: expect.stringContaining("no dated landing on main") });

    // Reached main before the walk's window (the train merged Nov 4 00:00, the window opens 06:00): the oldest
    // first-parent commit of main descending from the PR's merge, the train merge, dates its landing. Before it the
    // PR is in progress; after it, shipped.
    const late = [{ ...listed[0]!, updatedAt: "2026-11-20T00:00:00Z" }];
    const g = forgeFacts("example/widgets", repo, "2026-11-04T06:00:00Z", "2026-11-30T00:00:00Z", "main", () => late);
    expect(g.prs[0]).toMatchObject({ base: "trunk", mergeCommit: mergeA, landedAt: T("04T00:00:00") });
    expect(g.commits.find((c) => c.sha === mergeA)).toMatchObject({ defaultAt: T("04T00:00:00"), defaultAtBasis: "merge" });
    expect(deriveState([onA], g, T("03T12:00:00")).state).toBe("in_progress");
    expect(deriveState([onA], g, T("10T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    // The same PR recorded as based on main is still dated by when its merge reached main, the train merge.
    const direct = forgeFacts("example/widgets", repo, "2026-11-04T06:00:00Z", "2026-11-30T00:00:00Z", "main", () => [{ ...late[0]!, baseRefName: "main" }]);
    expect(direct.prs[0]!.landedAt).toBe(T("04T00:00:00"));
  });

  test("forge end to end: a branch-linked PR follows git revert -m 1 of its --no-ff merge and the revert of that revert, from any window start", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts, prsUpdatedSince } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-revert-merge");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    const head = (date: string) => git(["rev-parse", "HEAD"], date);
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["switch", "-q", "-c", "fix/r"], "2026-11-02T00:00:00Z");
    commit("r.txt", "2026-11-02T00:00:00Z");
    git(["switch", "-q", "main"], "2026-11-03T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge pull request #51", "fix/r"], "2026-11-03T00:00:00Z");
    const M = head("2026-11-03T00:00:00Z");
    // Control: another merged PR, never reverted, and an unrelated direct commit reverted in the same window.
    git(["switch", "-q", "-c", "fix/s"], "2026-11-03T06:00:00Z");
    commit("s.txt", "2026-11-03T06:00:00Z");
    git(["switch", "-q", "main"], "2026-11-03T12:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge pull request #52", "fix/s"], "2026-11-03T12:00:00Z");
    const M2 = head("2026-11-03T12:00:00Z");
    const U = commit("u.txt", "2026-11-04T00:00:00Z");
    git(["revert", "--no-edit", "-m", "1", M], "2026-11-05T00:00:00Z");
    const R = head("2026-11-05T00:00:00Z");
    git(["revert", "--no-edit", U], "2026-11-06T00:00:00Z");
    git(["revert", "--no-edit", R], "2026-11-07T00:00:00Z");
    git(["branch", "-q", "-D", "fix/r", "fix/s"], "2026-11-07T00:00:00Z"); // head branches deleted on merge
    const listed = [
      { url: "https://github.com/example/widgets/pull/51", state: "MERGED", createdAt: "2026-11-02T01:00:00Z", updatedAt: "2026-11-03T00:00:00Z", mergedAt: "2026-11-03T00:00:00Z", closedAt: "2026-11-03T00:00:00Z", headRefName: "fix/r", baseRefName: "main", mergeCommit: { oid: M }, headRefOid: null, isCrossRepository: false },
      { url: "https://github.com/example/widgets/pull/52", state: "MERGED", createdAt: "2026-11-03T07:00:00Z", updatedAt: "2026-11-03T12:00:00Z", mergedAt: "2026-11-03T12:00:00Z", closedAt: "2026-11-03T12:00:00Z", headRefName: "fix/s", baseRefName: "main", mergeCommit: { oid: M2 }, headRefOid: null, isCrossRepository: false },
    ];
    const ask = (id: string) => ({ id: `q-${id}`, text: `fix ${id}`, quotes: [], at: T("02T00:10:00"), session: { source: "claude" as const, sessionId: id }, outcomeId: null, evidence: [] });
    // No session-built commit: each PR links by its same-repository head branch alone.
    const onR = sess({ sessionId: "r", asked: [ask("r")], keys: keys({ branches: ["fix/r"] }) });
    const onS = sess({ sessionId: "s2", startedAt: T("03T06:00:00"), endedAt: T("03T07:00:00"), asked: [ask("s2")], keys: keys({ branches: ["fix/s"] }) });
    const state = (s: SessionFacts, forge: ForgeFacts, cut: string) => { const out = buildFeatures([s], { asOf: cut, forge }); expect(out).toHaveLength(1); return out[0]!.state; };
    // Windows starting before the merge, after it, and after the revert (only the restoration inside the window).
    for (const since of ["2026-11-01T00:00:00Z", "2026-11-04T00:00:00Z", "2026-11-06T00:00:00Z"]) {
      // The production listing filter: the PRs were last updated at their merge, before the later windows begin.
      const f = forgeFacts("example/widgets", repo, since, "2026-11-30T00:00:00Z", "main", (_r, from) => prsUpdatedSince(listed, from));
      // The pre-window state is verified, not assumed: the merge's full dated history is read whatever the start.
      // (Inside the first window the topic commit, the same patch, lands with the merge at the same instant.)
      expect([...new Set(f.commits.find((c) => c.sha === M)!.transitions?.map((t) => `${t.kind} ${t.at}`))].map((x) => x.split(" "))).toEqual([["landed", T("03T00:00:00")], ["reverted", T("05T00:00:00")], ["landed", T("07T00:00:00")]]);
      // Immediately before, at and after each transition (cuts are strict: a transition at the cut is not yet).
      const before = (d: string) => new Date(Date.parse(T(`${d}T00:00:00`)) - 1).toISOString();
      const after = (d: string) => new Date(Date.parse(T(`${d}T00:00:00`)) + 1).toISOString();
      expect(state(onR, f, before("03"))).toBe("in_progress"); // the merge
      expect(state(onR, f, T("03T00:00:00"))).toBe("in_progress");
      expect(state(onR, f, after("03"))).toBe("shipped");
      expect(state(onR, f, before("05"))).toBe("shipped"); // git revert -m 1 of the merge
      expect(state(onR, f, T("05T00:00:00"))).toBe("shipped");
      expect(state(onR, f, after("05"))).toBe("regressed");
      expect(state(onR, f, T("06T12:00:00"))).toBe("regressed");
      expect(state(onR, f, before("07"))).toBe("regressed"); // the revert of the revert restores it
      expect(state(onR, f, T("07T00:00:00"))).toBe("regressed");
      expect(state(onR, f, after("07"))).toBe("shipped");
      expect(state(onS, f, T("08T00:00:00"))).toBe("shipped");
      // The state at a cut never depends on how far collection runs: with until before the restoration, Nov 6
      // noon is regressed as it is above (and the control is shipped).
      const early = forgeFacts("example/widgets", repo, since, "2026-11-06T18:00:00Z", "main", (_r, from) => prsUpdatedSince(listed, from));
      expect(state(onR, early, T("06T12:00:00"))).toBe("regressed");
      expect(state(onR, early, after("05"))).toBe("regressed");
      expect(state(onR, early, before("05"))).toBe("shipped");
      expect(state(onS, early, T("06T12:00:00"))).toBe("shipped");
    }
  });

  test("forge end to end: a restoration made on a side branch is dated by the merge that integrates it, from any window start", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts, prsUpdatedSince } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-side-restore");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    const head = (date: string) => git(["rev-parse", "HEAD"], date);
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["switch", "-q", "-c", "fix/x"], "2026-11-01T12:00:00Z");
    commit("x.txt", "2026-11-01T12:00:00Z");
    git(["switch", "-q", "main"], "2026-11-02T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge pull request #81", "fix/x"], "2026-11-02T00:00:00Z"); // landed Nov 2
    const M = head("2026-11-02T00:00:00Z");
    git(["revert", "--no-edit", "-m", "1", M], "2026-11-03T00:00:00Z"); // reverted Nov 3
    const R = head("2026-11-03T00:00:00Z");
    git(["switch", "-q", "-c", "restore"], "2026-11-04T00:00:00Z");
    git(["revert", "--no-edit", R], "2026-11-04T00:00:00Z"); // restored on a side branch Nov 4
    git(["switch", "-q", "main"], "2026-11-05T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge restore", "restore"], "2026-11-05T00:00:00Z"); // integrated Nov 5
    git(["branch", "-q", "-D", "fix/x", "restore"], "2026-11-05T00:00:00Z");
    const listed = [{ url: "https://github.com/example/widgets/pull/81", state: "MERGED", createdAt: "2026-11-01T13:00:00Z", updatedAt: "2026-11-02T00:00:00Z", mergedAt: "2026-11-02T00:00:00Z", closedAt: "2026-11-02T00:00:00Z", headRefName: "fix/x", baseRefName: "main", mergeCommit: { oid: M }, headRefOid: null, isCrossRepository: false }];
    const ask = { id: "q-x", text: "fix x", quotes: [], at: T("01T12:10:00"), session: { source: "claude" as const, sessionId: "x" }, outcomeId: null, evidence: [] };
    const onX = sess({ sessionId: "x", startedAt: T("01T12:00:00"), endedAt: T("01T13:00:00"), asked: [ask], keys: keys({ branches: ["fix/x"] }) });
    const state = (f: ForgeFacts, cut: string) => { const out = buildFeatures([onX], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!.state; };
    for (const since of ["2026-11-01T00:00:00Z", "2026-11-04T00:00:00Z", "2026-11-06T00:00:00Z"]) {
      const f = forgeFacts("example/widgets", repo, since, "2026-11-30T00:00:00Z", "main", (_r, from) => prsUpdatedSince(listed, from));
      // Identical cuts for every window start: the side-branch restoration counts at its integrating merge, Nov 5.
      expect(state(f, T("02T12:00:00"))).toBe("shipped");
      expect(state(f, T("03T12:00:00"))).toBe("regressed");
      expect(state(f, T("04T12:00:00"))).toBe("regressed"); // restored on the side branch, not yet on main
      expect(state(f, T("05T00:00:00"))).toBe("regressed"); // at the integrating merge
      expect(state(f, T("06T00:00:00"))).toBe("shipped");
    }
  });

  test("forge end to end: a live branch tipped before the window that lands inside it keeps its landing at the same cut", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-old-tip");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["switch", "-q", "-c", "fix/r"], "2026-11-02T00:00:00Z");
    commit("r.txt", "2026-11-02T00:00:00Z"); // tip Nov 2, kept live
    git(["switch", "-q", "main"], "2026-11-05T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge fix/r", "fix/r"], "2026-11-05T00:00:00Z"); // lands Nov 5

    const ask = { id: "q-r", text: "fix r", quotes: [], at: T("02T00:10:00"), session: { source: "claude" as const, sessionId: "r" }, outcomeId: null, evidence: [] };
    // Branch-only session, no PR.
    const onR = sess({ sessionId: "r", asked: [ask], keys: keys({ branches: ["fix/r"] }) });
    const state = (f: ForgeFacts, cut: string) => { const out = buildFeatures([onR], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!.state; };
    for (const since of ["2026-11-01T00:00:00Z", "2026-11-04T00:00:00Z"]) {
      const f = forgeFacts("example/widgets", repo, since, "2026-11-30T00:00:00Z", "main", () => []);
      expect(f.branches?.find((b) => b.name === "fix/r")).toMatchObject({ landed: true, landedAt: T("05T00:00:00"), tipAt: T("02T00:00:00") });
      expect(state(f, T("04T12:00:00"))).toBe("in_progress");
      expect(state(f, T("05T00:00:00"))).toBe("in_progress");
      expect(state(f, T("06T00:00:00"))).toBe("shipped");
    }
  });

  test("forge end to end: a live branch's presence and a cut's state never depend on the seal; a later merge changes only later cuts", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-seal");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["switch", "-q", "-c", "fix/r"], "2026-11-02T00:00:00Z");
    commit("r.txt", "2026-11-02T00:00:00Z"); // tip Nov 2, kept live
    git(["switch", "-q", "main"], "2026-11-02T00:00:00Z");
    const ask = { id: "q-r", text: "fix r", quotes: [], at: T("04T00:10:00"), session: { source: "claude" as const, sessionId: "r" }, outcomeId: null, evidence: [] };
    // A branch-only Nov 4 session, no PR.
    const onR = sess({ sessionId: "r", startedAt: T("04T00:00:00"), endedAt: T("04T01:00:00"), asked: [ask], keys: keys({ branches: ["fix/r"] }) });
    const state = (f: ForgeFacts, cut: string) => { const out = buildFeatures([onR], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!.state; };
    const seal = (until: string) => forgeFacts("example/widgets", repo, "2026-11-04T00:00:00Z", until, "main", () => []);
    const before = state(seal("2026-11-07T00:00:00Z"), T("06T00:00:00"));
    expect(before).toBe("in_progress");
    // Append only a Nov 9 merge, then replay the same cut: outside the horizon (until Nov 7) and within it (Nov 30).
    git(["merge", "-q", "--no-ff", "-m", "Merge fix/r", "fix/r"], "2026-11-09T00:00:00Z");
    expect(state(seal("2026-11-07T00:00:00Z"), T("06T00:00:00"))).toBe(before);
    const within = seal("2026-11-30T00:00:00Z");
    expect(state(within, T("06T00:00:00"))).toBe(before);
    expect(state(within, T("09T00:00:00"))).toBe("in_progress"); // at the merge
    expect(state(within, T("10T00:00:00"))).toBe("shipped");
    // The window's start does not change it either.
    expect(state(forgeFacts("example/widgets", repo, "2026-11-01T00:00:00Z", "2026-11-30T00:00:00Z", "main", () => []), T("06T00:00:00"))).toBe(before);
  });

  test("forge end to end: a side branch's revert and restoration integrated by one merge keep that merge's date and order, from any window start", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts, prsUpdatedSince } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-one-merge");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    const head = (date: string) => git(["rev-parse", "HEAD"], date);
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["switch", "-q", "-c", "fix/x"], "2026-11-01T12:00:00Z");
    commit("x.txt", "2026-11-01T12:00:00Z");
    git(["switch", "-q", "main"], "2026-11-02T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge pull request #91", "fix/x"], "2026-11-02T00:00:00Z"); // M lands Nov 2
    const M = head("2026-11-02T00:00:00Z");
    git(["switch", "-q", "-c", "side"], "2026-11-03T00:00:00Z");
    git(["revert", "--no-edit", "-m", "1", M], "2026-11-03T00:00:00Z"); // side branch reverts Nov 3
    const R = head("2026-11-03T00:00:00Z");
    git(["revert", "--no-edit", R], "2026-11-04T00:00:00Z"); // and restores Nov 4
    git(["switch", "-q", "main"], "2026-11-05T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge side", "side"], "2026-11-05T00:00:00Z"); // both integrate Nov 5
    git(["branch", "-q", "-D", "fix/x", "side"], "2026-11-05T00:00:00Z");
    const listed = [{ url: "https://github.com/example/widgets/pull/91", state: "MERGED", createdAt: "2026-11-01T13:00:00Z", updatedAt: "2026-11-02T00:00:00Z", mergedAt: "2026-11-02T00:00:00Z", closedAt: "2026-11-02T00:00:00Z", headRefName: "fix/x", baseRefName: "main", mergeCommit: { oid: M }, headRefOid: null, isCrossRepository: false }];
    const ask = { id: "q-x", text: "fix x", quotes: [], at: T("01T12:10:00"), session: { source: "claude" as const, sessionId: "x" }, outcomeId: null, evidence: [] };
    const onX = sess({ sessionId: "x", startedAt: T("01T12:00:00"), endedAt: T("01T13:00:00"), asked: [ask], keys: keys({ branches: ["fix/x"] }) });
    const state = (f: ForgeFacts, cut: string) => { const out = buildFeatures([onX], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!.state; };
    for (const since of ["2026-11-01T00:00:00Z", "2026-11-06T00:00:00Z"]) for (const until of ["2026-11-07T00:00:00Z", "2026-11-08T00:00:00Z", "2026-11-30T00:00:00Z"]) {
      const f = forgeFacts("example/widgets", repo, since, until, "main", (_r, from) => prsUpdatedSince(listed, from));
      // The revert is dated Nov 5 by the merge that integrated it, never Nov 3, whatever the window's start.
      expect(f.commits.find((c) => c.sha === M)!.transitions?.find((t) => t.kind === "reverted")?.at).toBe(T("05T00:00:00"));
      expect(state(f, T("04T12:00:00"))).toBe("shipped"); // reverted only on the side branch
      expect(state(f, T("05T00:00:00"))).toBe("shipped"); // at the merge
      // After it: the revert and its restoration share the merge's instant, ordered revert first, so shipped.
      expect(state(f, T("06T00:00:00"))).toBe("shipped");
    }
  });

  test("forge end to end: a plain cherry-pick restoring a reverted patch counts whatever the window's start", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts, prsUpdatedSince } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-cherry-restore");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    const M = commit("m.txt", "2026-11-02T00:00:00Z"); // M lands Nov 2
    git(["revert", "--no-edit", M], "2026-11-03T00:00:00Z"); // reverted Nov 3
    git(["cherry-pick", M], "2026-11-04T00:00:00Z"); // a plain cherry-pick restores the identical patch Nov 4
    // The session made M; no PR.
    const ask = { id: "q-m", text: "fix m", quotes: [], at: T("02T00:00:00"), session: { source: "claude" as const, sessionId: "m" }, outcomeId: null, evidence: [] };
    const onM = sess({ sessionId: "m", startedAt: T("01T23:00:00"), endedAt: T("02T01:00:00"), asked: [ask], built: [{ id: "c", kind: "commit", what: "commit", ref: M.slice(0, 9), at: T("02T00:00:00"), session: { source: "claude", sessionId: "m" }, outcomeId: null, evidence: [] }] });
    const state = (f: ForgeFacts, cut: string) => { const out = buildFeatures([onM], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!.state; };
    for (const since of ["2026-11-01T00:00:00Z", "2026-11-05T00:00:00Z"]) {
      const f = forgeFacts("example/widgets", repo, since, "2026-11-08T00:00:00Z", "main", (_r, from) => prsUpdatedSince([], from));
      expect(state(f, T("02T12:00:00"))).toBe("shipped");
      expect(state(f, T("03T12:00:00"))).toBe("regressed");
      expect(state(f, T("04T00:00:00"))).toBe("regressed"); // at the cherry-pick
      expect(state(f, T("06T00:00:00"))).toBe("shipped");
    }
  });

  test("forge end to end: an open PR merged after the seal never appears retroactively at an earlier cut", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts, prsUpdatedSince } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-open-later");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["switch", "-q", "-c", "fix/o"], "2026-11-02T00:00:00Z");
    commit("o.txt", "2026-11-02T00:00:00Z");
    git(["switch", "-q", "main"], "2026-11-02T00:00:00Z");
    git(["branch", "-q", "-D", "fix/o"], "2026-11-02T00:00:00Z"); // no eligible live ref
    const open = { url: "https://github.com/example/widgets/pull/95", state: "OPEN", createdAt: "2026-11-02T01:00:00Z", updatedAt: "2026-11-02T01:00:00Z", mergedAt: null, closedAt: null, headRefName: "fix/o", baseRefName: "main", mergeCommit: null, headRefOid: null, isCrossRepository: false };
    // The same PR as listed after its Nov 9 merge (the mirror does not hold that merge at a Nov 7 seal).
    const merged = { ...open, state: "MERGED", updatedAt: "2026-11-09T00:00:00Z", mergedAt: "2026-11-09T00:00:00Z", closedAt: "2026-11-09T00:00:00Z", mergeCommit: { oid: "9".repeat(40) } };
    const ask = { id: "q-o", text: "fix o", quotes: [], at: T("02T00:10:00"), session: { source: "claude" as const, sessionId: "o" }, outcomeId: null, evidence: [] };
    const onO = sess({ sessionId: "o", asked: [ask], keys: keys({ branches: ["fix/o"] }) }); // same-repo, branch only
    const result = (pr: Record<string, unknown>) => { const f = forgeFacts("example/widgets", repo, "2026-11-04T00:00:00Z", "2026-11-07T00:00:00Z", "main", (_r, from) => prsUpdatedSince([pr], from)); const out = buildFeatures([onO], { asOf: T("06T00:00:00"), forge: f }); return [out[0]!.state, out[0]!.stateBasis]; };
    // Identical Nov 6 cut and Nov 7 seal, before and after the merge: the open PR counts both times.
    expect(result(open)).toEqual(["in_progress", "forge"]);
    expect(result(merged)).toEqual(result(open));
  });

  test("forge end to end: an unmerged branch cherry-picking a patch main added and reverted long ago has not landed", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const build = (name: string, restoreOnMain: boolean, revertAgain = false) => {
      const repo = join(tmp, name);
      mkdirSync(repo);
      const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
      const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
      git(["init", "-q", "-b", "main"], "2026-09-01T00:00:00Z");
      commit("base.txt", "2026-09-01T00:00:00Z");
      const P = commit("retry.txt", "2026-09-02T00:00:00Z"); // main adds the file Sep 2
      git(["revert", "--no-edit", P], "2026-09-03T00:00:00Z"); // and reverts it Sep 3
      git(["switch", "-q", "-c", "fix/retry"], "2026-11-05T00:00:00Z");
      git(["cherry-pick", P], "2026-11-05T00:00:00Z"); // an unmerged branch cherry-picks the same patch Nov 5
      const C = git(["rev-parse", "HEAD"], "2026-11-05T00:00:00Z");
      git(["switch", "-q", "main"], "2026-11-05T00:00:00Z");
      // Positive control: main itself restores the patch Nov 7, after the branch's work existed; then, optionally,
      // main reverts that restoration Nov 9.
      if (restoreOnMain) git(["cherry-pick", P], "2026-11-07T00:00:00Z");
      if (revertAgain) git(["revert", "--no-edit", "HEAD"], "2026-11-09T00:00:00Z");
      return { repo, C };
    };
    const ask = { id: "q-t", text: "retry", quotes: [], at: T("05T00:10:00"), session: { source: "claude" as const, sessionId: "t" }, outcomeId: null, evidence: [] };
    // A November worker with only the branch name.
    const onT = sess({ sessionId: "t", startedAt: T("05T00:00:00"), endedAt: T("05T01:00:00"), asked: [ask], keys: keys({ branches: ["fix/retry"] }) });
    const feature = (f: ForgeFacts, cut: string) => { const out = buildFeatures([onT], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!; };
    const stale = build("prlink-old-patch", false), restored = build("prlink-old-patch-restored", true), reReverted = build("prlink-old-patch-rereverted", true, true);
    // The same worker also linked by the SHA it actually cherry-picked Nov 5 (each history has its own).
    const withSha = (C: string) => sess({ ...onT, built: [{ id: "c", kind: "commit", what: "commit", ref: C.slice(0, 9), at: T("05T00:00:00"), session: { source: "claude", sessionId: "t" }, outcomeId: null, evidence: [] }] });
    const featureOf = (s: SessionFacts, f: ForgeFacts, cut: string) => { const out = buildFeatures([s], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!; };
    for (const since of ["2026-09-01T00:00:00Z", "2026-11-01T00:00:00Z"]) {
      const f = forgeFacts("example/widgets", stale.repo, since, "2026-11-30T00:00:00Z", "main", () => []);
      // The off-main commit inherits no landing or revert from before it existed.
      const own = f.commits.find((c) => c.sha === stale.C)!;
      expect(own.onDefaultBranch).toBe(false);
      expect(own.transitions ?? []).toEqual([]);
      expect(featureOf(withSha(stale.C), f, T("06T00:00:00")).state).toBe("in_progress");
      expect(featureOf(withSha(stale.C), f, T("08T00:00:00")).state).toBe("in_progress");
      // The branch has no effective landing (main still lacks the file), and its worker gets no landing credit.
      expect(f.branches?.find((b) => b.name === "fix/retry")).toMatchObject({ landed: false, landedAt: null, tipAt: T("05T00:00:00") });
      expect(feature(f, T("06T00:00:00")).state).toBe("in_progress");
      expect(feature(f, T("08T00:00:00")).state).toBe("in_progress");
      // The genuine main restoration lands it Nov 7, at the same cuts and for both starts.
      const g = forgeFacts("example/widgets", restored.repo, since, "2026-11-30T00:00:00Z", "main", () => []);
      expect(featureOf(withSha(restored.C), g, T("06T00:00:00")).state).toBe("in_progress");
      expect(featureOf(withSha(restored.C), g, T("08T00:00:00"))).toMatchObject({ state: "shipped", stateBasis: "forge" });
      expect(g.branches?.find((b) => b.name === "fix/retry")).toMatchObject({ landed: true, landedAt: T("07T00:00:00") });
      expect(feature(g, T("06T00:00:00")).state).toBe("in_progress");
      expect(feature(g, T("08T00:00:00"))).toMatchObject({ state: "shipped", stateBasis: "forge" });
      // Main reverts the restoration Nov 9: both evidence paths replay it, at all three cuts.
      const h = forgeFacts("example/widgets", reReverted.repo, since, "2026-11-30T00:00:00Z", "main", () => []);
      for (const s of [onT, withSha(reReverted.C)]) {
        expect(featureOf(s, h, T("06T00:00:00")).state).toBe("in_progress");
        expect(featureOf(s, h, T("08T00:00:00"))).toMatchObject({ state: "shipped", stateBasis: "forge" });
        expect(featureOf(s, h, T("10T00:00:00"))).toMatchObject({ state: "regressed", stateBasis: "forge" });
      }
    }
  });

  test("forge end to end: a retained branch whose integrated tip main later reverts replays the revert on both evidence paths", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const build = (name: string, ff: boolean) => {
      const repo = join(tmp, name);
      mkdirSync(repo);
      const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
      const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
      git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
      commit("base.txt", "2026-11-01T00:00:00Z");
      git(["switch", "-q", "-c", "fix/t"], "2026-11-05T00:00:00Z");
      const tip = commit("t.txt", "2026-11-05T00:00:00Z"); // tip Nov 5
      git(["switch", "-q", "main"], "2026-11-05T00:00:00Z");
      git(["merge", "-q", ff ? "--ff-only" : "--no-ff", ...(ff ? [] : ["-m", "Merge fix/t"]), "fix/t"], "2026-11-05T00:00:00Z"); // integrated Nov 5, branch kept
      git(["revert", "--no-edit", tip], "2026-11-09T00:00:00Z"); // main reverts the tip Nov 9
      return { repo, tip };
    };
    const ask = { id: "q-t", text: "fix t", quotes: [], at: T("05T00:10:00"), session: { source: "claude" as const, sessionId: "t" }, outcomeId: null, evidence: [] };
    const branchOnly = sess({ sessionId: "t", startedAt: T("04T23:00:00"), endedAt: T("05T01:00:00"), asked: [ask], keys: keys({ branches: ["fix/t"] }) });
    const bySha = (tip: string) => sess({ ...branchOnly, built: [{ id: "c", kind: "commit", what: "commit", ref: tip.slice(0, 9), at: T("05T00:00:00"), session: { source: "claude", sessionId: "t" }, outcomeId: null, evidence: [] }] });
    const featureOf = (s: SessionFacts, f: ForgeFacts, cut: string) => { const out = buildFeatures([s], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!; };
    for (const [name, ff] of [["prlink-retained-ff", true], ["prlink-retained-noff", false]] as const) {
      const { repo, tip } = build(name, ff);
      for (const since of ["2026-11-01T00:00:00Z", "2026-11-06T00:00:00Z"]) {
        const f = forgeFacts("example/widgets", repo, since, "2026-11-30T00:00:00Z", "main", () => []);
        // The credited landing keeps its identity although main..fix/t is empty after integration.
        expect(f.branches?.find((b) => b.name === "fix/t")).toMatchObject({ landed: true, landedAt: T("05T00:00:00"), landedBy: tip });
        for (const s of [branchOnly, bySha(tip)]) {
          expect(featureOf(s, f, T("06T00:00:00"))).toMatchObject({ state: "shipped", stateBasis: "forge" });
          expect(featureOf(s, f, T("09T00:00:00"))).toMatchObject({ state: "shipped", stateBasis: "forge" }); // at the revert
          expect(featureOf(s, f, T("10T00:00:00"))).toMatchObject({ state: "regressed", stateBasis: "forge" });
        }
      }
    }
  });

  test("forge end to end: a retained two-commit branch whose integrating merge main reverts with -m 1, then restores", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-retained-merge-revert");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    const head = (date: string) => git(["rev-parse", "HEAD"], date);
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    git(["switch", "-q", "-c", "fix/two"], "2026-11-05T00:00:00Z");
    commit("a.txt", "2026-11-05T00:00:00Z");
    const tip = commit("b.txt", "2026-11-06T00:00:00Z"); // two commits, distinct files
    git(["switch", "-q", "main"], "2026-11-07T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge fix/two", "fix/two"], "2026-11-07T00:00:00Z"); // branch kept
    const M = head("2026-11-07T00:00:00Z");
    git(["revert", "--no-edit", "-m", "1", M], "2026-11-09T00:00:00Z"); // removes both files
    const R = head("2026-11-09T00:00:00Z");
    git(["revert", "--no-edit", R], "2026-11-11T00:00:00Z"); // the revert of the revert restores them
    const ask = { id: "q-two", text: "fix two", quotes: [], at: T("05T00:10:00"), session: { source: "claude" as const, sessionId: "two" }, outcomeId: null, evidence: [] };
    const branchOnly = sess({ sessionId: "two", startedAt: T("04T23:00:00"), endedAt: T("06T01:00:00"), asked: [ask], keys: keys({ branches: ["fix/two"] }) });
    const withTip = sess({ ...branchOnly, built: [{ id: "c", kind: "commit", what: "commit", ref: tip.slice(0, 9), at: T("06T00:00:00"), session: { source: "claude", sessionId: "two" }, outcomeId: null, evidence: [] }] });
    // The same worker with only the tip's SHA: no branch name, so no branch facts.
    const tipOnly = sess({ ...withTip, keys: keys({ branches: [] }) });
    const featureOf = (s: SessionFacts, f: ForgeFacts, cut: string) => { const out = buildFeatures([s], { asOf: cut, forge: f }); expect(out).toHaveLength(1); return out[0]!; };
    for (const since of ["2026-11-01T00:00:00Z", "2026-11-08T00:00:00Z"]) {
      const f = forgeFacts("example/widgets", repo, since, "2026-11-30T00:00:00Z", "main", () => []);
      // Both identities: the tip that landed and the merge the reversal names.
      expect(f.branches?.find((b) => b.name === "fix/two")).toMatchObject({ landed: true, landedAt: T("07T00:00:00"), landedBy: tip, landedMerge: M });
      expect(f.commits.find((c) => c.sha === tip)).toMatchObject({ mergedBy: M });
      for (const s of [branchOnly, withTip, tipOnly]) {
        expect(featureOf(s, f, T("08T00:00:00"))).toMatchObject({ state: "shipped", stateBasis: "forge" });
        expect(featureOf(s, f, T("09T00:00:00"))).toMatchObject({ state: "shipped", stateBasis: "forge" }); // the exact revert instant
        expect(featureOf(s, f, T("10T00:00:00"))).toMatchObject({ state: "regressed", stateBasis: "forge" });
        expect(featureOf(s, f, T("12T00:00:00"))).toMatchObject({ state: "shipped", stateBasis: "forge" }); // after the revert of the revert
      }
    }
  });

  test("forge end to end: a live branch name reused weeks later is not the earlier worker's", async () => {
    const { execFileSync } = await import("node:child_process");
    const { forgeFacts, prsUpdatedSince } = await import("../backfill/forge.ts");
    const repo = join(tmp, "prlink-reused-branch");
    mkdirSync(repo);
    const git = (args: string[], date: string) => execFileSync("git", ["-C", repo, ...args], { env: { ...process.env, GIT_AUTHOR_DATE: date, GIT_COMMITTER_DATE: date, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" }, encoding: "utf8" }).trim();
    const commit = (file: string, date: string) => { writeFileSync(join(repo, file), file); git(["add", file], date); git(["commit", "-q", "-m", file], date); return git(["rev-parse", "HEAD"], date); };
    git(["init", "-q", "-b", "main"], "2026-11-01T00:00:00Z");
    commit("base.txt", "2026-11-01T00:00:00Z");
    // Valid: fix/v, the worker's own branch, tip Nov 4, merged Nov 5 and kept live.
    git(["switch", "-q", "-c", "fix/v"], "2026-11-04T00:00:00Z");
    commit("v.txt", "2026-11-04T00:00:00Z");
    git(["switch", "-q", "main"], "2026-11-05T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge pull request #71", "fix/v"], "2026-11-05T00:00:00Z");
    const MV = git(["rev-parse", "HEAD"], "2026-11-05T00:00:00Z");
    // Unrelated: fix/r reused by later work, tip Nov 25, merged Nov 26 and kept live.
    git(["switch", "-q", "-c", "fix/r"], "2026-11-25T00:00:00Z");
    commit("r.txt", "2026-11-25T00:00:00Z");
    git(["switch", "-q", "main"], "2026-11-26T00:00:00Z");
    git(["merge", "-q", "--no-ff", "-m", "Merge pull request #72", "fix/r"], "2026-11-26T00:00:00Z");
    const MR = git(["rev-parse", "HEAD"], "2026-11-26T00:00:00Z");
    const listed = [
      { url: "https://github.com/example/widgets/pull/71", state: "MERGED", createdAt: "2026-11-04T01:00:00Z", updatedAt: "2026-11-05T00:00:00Z", mergedAt: "2026-11-05T00:00:00Z", closedAt: "2026-11-05T00:00:00Z", headRefName: "fix/v", baseRefName: "main", mergeCommit: { oid: MV }, headRefOid: null, isCrossRepository: false },
      { url: "https://github.com/example/widgets/pull/72", state: "MERGED", createdAt: "2026-11-25T01:00:00Z", updatedAt: "2026-11-26T00:00:00Z", mergedAt: "2026-11-26T00:00:00Z", closedAt: "2026-11-26T00:00:00Z", headRefName: "fix/r", baseRefName: "main", mergeCommit: { oid: MR }, headRefOid: null, isCrossRepository: false },
    ];
    const f = forgeFacts("example/widgets", repo, "2026-11-01T00:00:00Z", "2026-11-30T00:00:00Z", "main", (_r, from) => prsUpdatedSince(listed, from));
    expect(f.branches?.find((b) => b.name === "fix/r")).toMatchObject({ landed: true, tipAt: T("25T00:00:00") });
    const ask = (id: string) => ({ id: `q-${id}`, text: `fix ${id}`, quotes: [], at: T("02T00:10:00"), session: { source: "claude" as const, sessionId: id }, outcomeId: null, evidence: [] });
    // Nov 2 workers, each with only its branch name.
    const onR = sess({ sessionId: "wr", asked: [ask("wr")], keys: keys({ branches: ["fix/r"] }) });
    const onV = sess({ sessionId: "wv", asked: [ask("wv")], keys: keys({ branches: ["fix/v"] }) });
    const one = (s: SessionFacts) => { const out = buildFeatures([s], { asOf: T("27T00:00:00"), forge: f }); expect(out).toHaveLength(1); return out[0]!; };
    expect(one(onR)).toMatchObject({ state: "abandoned", stateBasis: "analysis" });
    expect(one(onV)).toMatchObject({ state: "shipped", stateBasis: "forge" });
  });

  test("a head branch reused after the feature is not its PR: branch-only credit ends seven days after the last working session", () => {
    const at = (d: string) => T(d);
    const pr = (opened: string, merged: string) => ({ prs: [{ ref: "https://github.com/example/widgets/pull/61", state: "merged" as const, at: opened, mergedAt: merged, base: "main", branch: "fix/r", headSameRepo: true }], commits: [], flags: [] });
    const built = [{ id: "c", kind: "claim" as const, what: "c", ref: null, at: at("02T00:30:00"), session: { source: "claude" as const, sessionId: "s" }, outcomeId: null, evidence: [] }];
    // A Nov 2 worker with only branch fix/r (its last activity ends Nov 2 01:00).
    const worker = sess({ built, keys: keys({ branches: ["fix/r"] }) });
    // Unrelated: a same-repository PR opened Nov 25 and merged Nov 26 under the reused name. It stays abandoned.
    expect(deriveState([worker], pr(at("25T00:00:00"), at("26T00:00:00")), at("27T00:00:00")).state).toBe("abandoned");
    expect(deriveState([worker], { prs: [], commits: [], flags: [] }, at("27T00:00:00")).state).toBe("abandoned");
    // Valid: opened two days after the session, merged Nov 5.
    expect(deriveState([worker], pr(at("04T00:00:00"), at("05T00:00:00")), at("27T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    // The boundary: opened exactly seven days after the session's end still credits; a millisecond later does not.
    const edge = at("09T01:00:00");
    expect(deriveState([worker], pr(edge, at("10T00:00:00")), at("27T00:00:00")).state).toBe("shipped");
    expect(deriveState([worker], pr(new Date(Date.parse(edge) + 1).toISOString(), at("10T00:00:00")), at("27T00:00:00")).state).toBe("abandoned");
  });

  test("a head branch reused long before the feature is not its PR; a forge without landedAt reads mergedAt", () => {
    const old = { prs: [{ ref: "https://github.com/example/widgets/pull/9", state: "merged" as const, at: "2026-10-01T00:00:00.000Z", mergedAt: "2026-10-02T00:00:00.000Z", branch: "fix/a", headSameRepo: true }], commits: [], flags: [] };
    const onA = sess({ keys: keys({ branches: ["fix/a"] }), built: [{ id: "y", kind: "claim", what: "c", ref: null, at: T("02T00:30:00"), session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] }] });
    expect(deriveState([onA], old, T("10T00:00:00")).basis).toBe("analysis");
    const recent = { ...old, prs: [{ ...old.prs[0]!, at: T("02T02:00:00"), mergedAt: T("03T00:00:00") }] };
    expect(deriveState([onA], recent, T("10T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    expect(deriveState([onA], recent, T("02T12:00:00")).state).toBe("in_progress");
  });

  test("branch-only PR credit needs a confirmed same-repository head; explicit PR or commit evidence still links a fork's PR", () => {
    const X = "7654321".padEnd(40, "0");
    const pr = (over: Record<string, unknown>) => ({ prs: [{ ref: "https://github.com/example/widgets/pull/11", state: "merged" as const, at: T("02T02:00:00"), mergedAt: T("03T00:00:00"), base: "main", branch: "fix/a", ...over }], commits: [], flags: [] });
    const claim = [{ id: "y", kind: "claim" as const, what: "c", ref: null, at: T("02T00:30:00"), session: { source: "claude" as const, sessionId: "s" }, outcomeId: null, evidence: [] }];
    const onA = sess({ keys: keys({ branches: ["fix/a"] }), built: claim });
    // Positive: the head branch is in this repository.
    expect(deriveState([onA], pr({ headSameRepo: true }), T("10T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    // Negative: a fork's branch of the same name, and a legacy forge that never recorded the head's repository.
    expect(deriveState([onA], pr({ headSameRepo: false }), T("10T00:00:00")).basis).toBe("analysis");
    expect(deriveState([onA], pr({}), T("10T00:00:00")).basis).toBe("analysis");
    // A fork's PR the session created still links.
    const created = sess({ keys: keys({ branches: ["fix/a"], prs: ["https://github.com/example/widgets/pull/11"] }), built: [{ id: "p", kind: "pr", what: "created", ref: "https://github.com/example/widgets/pull/11", at: T("02T02:00:00"), session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] }] });
    expect(deriveState([created], pr({ headSameRepo: false }), T("10T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    expect(deriveState([created], pr({}), T("10T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    // So does a fork's merged PR holding a commit the session made.
    const committed = sess({ keys: keys({ branches: ["fix/a"] }), built: [{ id: "x", kind: "commit", what: "commit", ref: X.slice(0, 9), at: T("02T00:30:00"), session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] }] });
    expect(deriveState([committed], pr({ headSameRepo: false, mergeCommit: "f".repeat(40), landedAt: T("03T00:00:00"), commits: [X] }), T("10T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
  });

  test("forge.json: a commit's mergedBy is optional (older files load) and a full id when present", async () => {
    const { parseForge } = await import("../bench/corpus.ts");
    const commit = (over: Record<string, unknown>) => ({ prs: [], flags: [], commits: [{ sha: "a".repeat(40), at: "2026-11-01T00:00:00.000Z", onDefaultBranch: true, defaultAt: "2026-11-02T00:00:00.000Z", defaultAtBasis: "merge", ...over }] });
    expect(parseForge(commit({})).commits[0]!.mergedBy).toBeUndefined();
    expect(parseForge(commit({ mergedBy: "b".repeat(40) })).commits[0]!.mergedBy).toBe("b".repeat(40));
    expect(() => parseForge(commit({ mergedBy: "bbbbbbb" }))).toThrow(/mergedBy/u);
  });

  test("forge: headSameRepo comes from isCrossRepository and stays absent when gh omits it", async () => {
    const { parseForge } = await import("../bench/corpus.ts");
    const pr = (headSameRepo: unknown) => ({ prs: [{ ref: "https://github.com/example/widgets/pull/1", state: "open", at: "2026-11-01T00:00:00.000Z", headSameRepo }], commits: [], flags: [] });
    expect(parseForge(pr(true)).prs[0]!.headSameRepo).toBe(true);
    expect(parseForge(pr(false)).prs[0]!.headSameRepo).toBe(false);
    expect(() => parseForge(pr("yes"))).toThrow(/headSameRepo/u);
    expect(() => parseForge(pr(1))).toThrow(/headSameRepo/u);
  });

  test("a branch-linked PR follows its merge commit's dated revert and re-landing through buildFeatures", () => {
    const M = "1".repeat(40), R = "2".repeat(40), L = "3".repeat(40), U = "4".repeat(40), UR = "5".repeat(40);
    const pr = { ref: "https://github.com/example/widgets/pull/41", state: "merged" as const, at: T("02T02:00:00"), mergedAt: T("03T00:00:00"), base: "main", branch: "fix/r", headSameRepo: true, mergeCommit: M, landedAt: T("03T00:00:00") };
    // The exact merge commit: landed Nov 3, reverted Nov 5, its patch re-landed Nov 7.
    const merge = { sha: M, at: T("03T00:00:00"), onDefaultBranch: true, defaultAt: T("03T00:00:00"), defaultAtBasis: "merge" as const, revertedBy: R, revertedAt: T("05T00:00:00"),
      transitions: [{ at: T("03T00:00:00"), kind: "landed" as const, by: M, seq: 1, step: 1 }, { at: T("05T00:00:00"), kind: "reverted" as const, by: R, seq: 2, step: 2 }, { at: T("07T00:00:00"), kind: "landed" as const, by: L, seq: 3, step: 3 }] };
    // An unrelated commit reverted in the same window: never this feature's.
    const unrelated = { sha: U, at: T("02T00:00:00"), onDefaultBranch: true, defaultAt: T("02T00:00:00"), defaultAtBasis: "merge" as const, revertedBy: UR, revertedAt: T("05T00:00:00") };
    const ask = { id: "q", text: "fix the retry path", quotes: [], at: T("02T00:10:00"), session: { source: "claude" as const, sessionId: "s" }, outcomeId: null, evidence: [] };
    // No session-built commit: the PR links by its same-repository head branch alone.
    const s = sess({ asked: [ask], keys: keys({ branches: ["fix/r"] }) });
    const state = (forge: ForgeFacts, cut: string) => { const out = buildFeatures([s], { asOf: cut, forge }); expect(out).toHaveLength(1); return out[0]!.state; };
    const withMerge = { prs: [pr], commits: [merge, unrelated], flags: [] };
    expect(state(withMerge, T("04T00:00:00"))).toBe("shipped");
    expect(state(withMerge, T("05T00:00:00"))).toBe("shipped"); // at the revert: not yet before the cut
    expect(state(withMerge, T("06T00:00:00"))).toBe("regressed");
    expect(state(withMerge, T("07T00:00:00"))).toBe("regressed"); // at the re-landing
    expect(state(withMerge, T("08T00:00:00"))).toBe("shipped");
    // Control: only the unrelated revert is in the forge; the PR stays shipped.
    expect(state({ prs: [pr], commits: [unrelated], flags: [] }, T("06T00:00:00"))).toBe("shipped");
    // A fork head of the same name links nothing, so its merge commit's revert is not this feature's either.
    expect(buildFeatures([s], { asOf: T("06T00:00:00"), forge: { prs: [{ ...pr, headSameRepo: false }], commits: [merge], flags: [] } })[0]!.stateBasis).toBe("analysis");
  });

  test("a PR lands at a cut only when its merge precedes the cut, whatever landedAt says", () => {
    const pr = (over: Record<string, unknown>) => ({ prs: [{ ref: "https://github.com/example/widgets/pull/31", state: "merged" as const, at: T("02T02:00:00"), base: "main", branch: "fix/m", headSameRepo: true, mergeCommit: "f".repeat(40), landedAt: T("03T00:00:00"), ...over }], commits: [], flags: [] });
    const onM = sess({ keys: keys({ branches: ["fix/m"] }), built: [{ id: "y", kind: "claim", what: "c", ref: null, at: T("02T00:30:00"), session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] }] });
    expect(deriveState([onM], pr({ mergedAt: T("03T00:00:00") }), T("05T00:00:00"))).toMatchObject({ state: "shipped", basis: "forge" });
    // landedAt before the cut, mergedAt at or after it: not yet merged at the cut, so no landing.
    expect(deriveState([onM], pr({ mergedAt: T("05T00:00:00") }), T("05T00:00:00")).state).toBe("in_progress");
    expect(deriveState([onM], pr({ mergedAt: T("06T00:00:00") }), T("05T00:00:00")).state).toBe("in_progress");
    // An undated merge has no known landing either.
    expect(deriveState([onM], pr({ mergedAt: null }), T("05T00:00:00")).state).toBe("in_progress");
  });

  test("a PR links by a session's commit only through a merge known before the cut", () => {
    const X = "1234567".padEnd(40, "0");
    const at = (n: number) => T(`0${n}T00:00:00`);
    const forge = (over: Record<string, unknown>) => ({ prs: [{ ref: "https://github.com/example/widgets/pull/7", state: "merged" as const, at: at(1), mergedAt: at(5), base: "main", mergeCommit: "f".repeat(40), landedAt: at(5), commits: [X], ...over }], commits: [], flags: [] });
    const s = sess({ startedAt: at(2), endedAt: T("02T01:00:00"), built: [{ id: "x", kind: "commit", what: "commit", ref: X.slice(0, 9), at: T("02T00:30:00"), session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [] }] });
    // Merged Nov 5: before it, the PR's list is not yet fixed, so the commit does not link it.
    expect(deriveState([s], forge({}), at(4)).basis).toBe("analysis");
    expect(deriveState([s], forge({}), at(6))).toMatchObject({ state: "shipped", basis: "forge" });
    // An open PR's (final) list never links, at any cut.
    expect(deriveState([s], forge({ state: "open", mergedAt: null, mergeCommit: undefined, landedAt: undefined }), at(9)).basis).toBe("analysis");
  });

  test("forge.json: a PR landing needs its merge commit; PR commits are full ids", async () => {
    const { parseForge } = await import("../bench/corpus.ts");
    const pr = (over: Record<string, unknown>) => ({ prs: [{ ref: "https://github.com/example/widgets/pull/1", state: "merged", at: "2026-11-01T00:00:00.000Z", ...over }], commits: [], flags: [] });
    const sha = "a".repeat(40);
    expect(() => parseForge(pr({ mergeCommit: sha, landedAt: null, mergedAt: "2026-11-02T00:00:00.000Z", commits: [sha], base: "trunk" }))).not.toThrow();
    expect(() => parseForge(pr({ landedAt: "2026-11-02T00:00:00.000Z" }))).toThrow(/merge commit/);
    expect(() => parseForge(pr({ mergeCommit: sha, landedAt: "2026-11-31T00:00:00.000Z" }))).toThrow(/valid time/);
    expect(() => parseForge(pr({ state: "open", mergeCommit: sha }))).toThrow(/merge commit/);
    expect(() => parseForge(pr({ commits: ["abc1234"] }))).toThrow(/full commit ids/);
    expect(() => parseForge(pr({ commits: [] }))).toThrow(/full commit ids/);
    expect(() => parseForge(pr({ state: "open", commits: [sha] }))).toThrow(/merged at a valid time/);
    expect(() => parseForge(pr({ commits: [sha] }))).toThrow(/merged at a valid time/);
    expect(() => parseForge(pr({ mergedAt: "2026-11-02T00:00:00.000Z", commits: [sha] }))).not.toThrow();
    expect(() => parseForge(pr({ landedSeq: 1 }))).toThrow(/unknown field/);
  });

  test("approval assessors join features but never found one or make one alone", async () => {
    const { isApprovalAssessor } = await import("../features/extract.ts");
    const human = (at: string, text: string) => ({ id: `r-${at}`, kind: "human-message", at, summary: text, detail: text, source: "codex", sessionId: "a", truncated: false, isError: null, toolCallId: null, locator: { eventUid: null, toolUseId: null, fileEditId: null } });
    const snap = (source: string, ...refs: unknown[]) => ({ source, sessionId: "a", evidence: { references: refs } }) as unknown as SessionAnalysisSnapshot;
    const PRE = "The following is the Codex agent history whose request action you are assessing.";
    expect(isApprovalAssessor(snap("codex", human("2026-11-02T00:00:00Z", PRE)))).toBe(true);
    expect(isApprovalAssessor(snap("codex", human("2026-11-02T00:00:00Z", "The following is the Codex agent history format I want you to document.")))).toBe(false);
    expect(isApprovalAssessor(snap("codex", human("2026-11-02T00:00:00Z", "The following is the Codex agent history whose request action you are assessing format documentation.")))).toBe(false);
    expect(isApprovalAssessor(snap("codex", human("2026-11-02T00:00:00Z", "  The following is the Codex agent history added since your last approval assessment:\n<agent_history>...</agent_history>")))).toBe(true);
    expect(isApprovalAssessor(snap("codex", human("2026-11-02T00:00:00Z", "The following is the Codex agent history whose request action you are assessing:\n<agent_history>...</agent_history>")))).toBe(true);
    // The first human message by time decides; another harness, or the words later in a session, never do.
    expect(isApprovalAssessor(snap("codex", human("2026-11-02T01:00:00Z", PRE), human("2026-11-02T00:00:00Z", "fix the lease bug")))).toBe(false);
    expect(isApprovalAssessor(snap("claude", human("2026-11-02T00:00:00Z", PRE)))).toBe(false);
    expect(isApprovalAssessor(snap("codex", human("2026-11-02T00:00:00Z", `please read: ${PRE}`)))).toBe(false);

    const ask = (id: string, text: string) => ({ id, text, quotes: [], at: T("02T00:10:00"), session: { source: "codex", sessionId: id }, outcomeId: null, evidence: [] });
    const work = sess({ source: "codex", sessionId: "w", startedAt: T("02T00:05:00"), asked: [ask("w", "fix the lease bug")], keys: keys({ branches: ["fix/a"] }) });
    const assessor = sess({ source: "codex", sessionId: "a", role: "approval_assessor", startedAt: T("02T00:00:00"), asked: [ask("a", "assess whether git push is safe")], keys: keys({ branches: ["fix/a"] }) });
    const alone = sess({ source: "codex", sessionId: "z", role: "approval_assessor", asked: [ask("z", "assess rm")], keys: keys({ branches: ["fix/z"] }) });
    const out = buildFeatures([work, assessor, alone], { asOf: T("10T00:00:00") });
    expect(out).toHaveLength(1);
    expect(out[0]!.sessions.map((s) => [s.sessionId, s.role])).toEqual([["w", "founding"], ["a", "contributing"]]);
    expect(out[0]!.asked.map((a) => a.text)).toEqual(["fix the lease bug"]);
  });

  test("a later approval assessor neither hides the worker's unmet gaps nor resets staleness", () => {
    const merged = { prs: [{ ref: "https://github.com/example/widgets/pull/21", state: "merged" as const, at: T("02T02:00:00"), mergedAt: T("03T00:00:00"), base: "main", branch: "fix/g", headSameRepo: true }], commits: [], flags: [] };
    const gap = { id: "g", kind: "unmet" as const, text: "retries are not wired", askedId: null, at: T("02T00:50:00"), session: { source: "claude" as const, sessionId: "w" }, evidence: [] };
    const work = sess({ sessionId: "w", gaps: [gap], keys: keys({ branches: ["fix/g"] }) });
    // As buildFeatures passes it: an assessor contributes keys and time only, its analysis emptied.
    const assessor = sess({ source: "codex", sessionId: "a", role: "approval_assessor", startedAt: T("04T00:00:00"), endedAt: T("04T01:00:00"), keys: keys({ branches: ["fix/g"] }) });
    expect(deriveState([work], merged, T("10T00:00:00")).state).toBe("partial");
    expect(deriveState([work, assessor], merged, T("10T00:00:00")).state).toBe("partial");
    // Staleness: 21 days after the worker's last activity, an assessor 20 days later does not revive the feature.
    const built = [{ id: "c", kind: "claim" as const, what: "c", ref: null, at: T("02T00:30:00"), session: { source: "claude" as const, sessionId: "w" }, outcomeId: null, evidence: [] }];
    const idle = sess({ sessionId: "w", built, keys: keys({ branches: ["fix/none"] }) });
    const late = { ...assessor, startedAt: T("22T00:00:00"), endedAt: T("22T01:00:00") };
    const cut = "2026-11-25T00:00:00.000Z";
    const empty = { prs: [], commits: [], flags: [] };
    expect(deriveState([idle], empty, cut).state).toBe("abandoned");
    expect(deriveState([idle, late], empty, cut).state).toBe("abandoned");
  });
});
