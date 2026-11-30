/** Linking signals added with the first corpus's fragment diagnosis: families, coordinator caps, mentioned commits. */
import { describe, expect, test } from "bun:test";
import { buildFeatures, deriveState, factsAsOf, withCommitBranches, withoutBaseCommits } from "../features/build.ts";
import { branchStem, DEFAULT_LINK_PARAMS, linkSessions } from "../features/link.ts";
import { parseForge } from "../bench/corpus.ts";
import type { ForgeFacts, LinkKeys, SessionFacts } from "../features/types.ts";

const REPO = "example/widgets";
function facts(sessionId: string, keys: Partial<LinkKeys> = {}, startedAt = "2026-10-01T10:00:00.000Z", built: SessionFacts["built"] = []): SessionFacts {
  return {
    source: "claude", sessionId, analyzedAt: startedAt, startedAt, endedAt: startedAt.replace("10:00", "11:00"), title: sessionId,
    asked: [], built, gaps: [], rationale: [], outcomeStatuses: [], dropped: {},
    keys: { repo: REPO, branches: [], prs: [], commits: [], files: [], taskRefs: [], parents: [], ...keys },
  };
}
const groupOf = (groups: SessionFacts[][], id: string) => groups.find((g) => g.some((s) => s.sessionId === id))!.map((s) => s.sessionId).sort();
const sha = (c: string) => c.repeat(40).slice(0, 40);

describe("commit identity", () => {
  const A = "abcdef1" + "0".repeat(33), B = "abcdef1" + "1".repeat(33);
  const cut = "2026-11-01T00:00:00.000Z";
  const branch = (name: string, commit: string) => ({ name, landed: false, landedAt: null, tipAt: "2026-10-01T00:00:00.000Z", commits: [commit] });
  const commit = (ref: string): SessionFacts => facts(ref, { commits: [ref] }, undefined, [{ id: ref, kind: "commit", what: "commit", ref, at: "2026-10-01T10:30:00.000Z", session: { source: "claude", sessionId: ref }, outcomeId: null, evidence: [] }]);
  const forge: ForgeFacts = { prs: [], flags: [], commits: [], branches: [branch("review/a", A), branch("review/b", B)] };

  test("distinct full hashes sharing seven characters never link; identical full hashes do", () => {
    const sessions = [facts("a", { commits: [A] }), facts("b", { commits: [B] }), facts("copy", { commits: [A] }), facts("short", { commits: ["abcdef1"] })];
    const linked = linkSessions(sessions);
    expect(groupOf(linked.groups, "a")).toEqual(["a", "copy"]);
    expect(groupOf(linked.groups, "b")).toEqual(["b"]);
    expect(groupOf(linked.groups, "short")).toEqual(["short"]);
    expect(linked.links).toHaveLength(1);
    expect(linked.links[0]).toMatchObject({ signal: "commit", value: A });
    // An unresolved abbreviation is never an identity, even when repeated.
    expect(linkSessions([facts("x", { commits: ["abcdef1"] }), facts("y", { commits: ["abcdef1"] })]).groups).toHaveLength(2);
  });

  test("a branch abbreviation must resolve to one full hash across the whole forge", () => {
    expect(withCommitBranches(facts("s", { commits: ["abcdef1"] }), forge, cut).keys.branches).toEqual([]);
    expect(withCommitBranches(facts("s", { commits: [A] }), forge, cut).keys.branches).toEqual(["review/a"]);
    expect(withCommitBranches(facts("s", { commits: ["abcdef10"] }), forge, cut).keys.branches).toEqual(["review/a"]);
    const shared = { ...forge, branches: [branch("review/a", A), branch("review/c", A)] };
    expect(withCommitBranches(facts("s", { commits: ["abcdef1"] }), shared, cut).keys.branches).toEqual(["review/a", "review/c"]);
    const elsewhere = { ...forge, branches: [branch("review/a", A)], commits: [{ sha: B, at: cut, onDefaultBranch: false }] };
    expect(withCommitBranches(facts("s", { commits: ["abcdef1"] }), elsewhere, cut).keys.branches).toEqual([]);
  });

  test("a future-only identity cannot create a historical abbreviation link", () => {
    const sessions = [facts("short", { commits: ["abcdef1"] }), facts("full", { commits: [A] })];
    const empty: ForgeFacts = { prs: [], flags: [], commits: [] };
    const build = (repository: ForgeFacts) => buildFeatures(sessions, { asOf: cut, forge: repository });
    expect(build(empty)).toHaveLength(2);
    for (const at of [cut, "2026-12-01T00:00:00.000Z"]) {
      const features = build({ ...empty, commits: [{ sha: A, at, onDefaultBranch: false }] });
      expect(features).toHaveLength(2);
      expect(features.flatMap((f) => f.links)).toEqual([]);
    }
    const known = build({ ...empty, commits: [{ sha: A, at: "2026-10-01T10:30:00.000Z", onDefaultBranch: false }] });
    expect(known).toHaveLength(1);
    expect(known[0]!.links).toMatchObject([{ signal: "commit", value: A }]);
    // A future collision may deny an abbreviation; it must never make it resolvable.
    expect(build({ ...empty, commits: [
      { sha: A, at: "2026-10-01T10:30:00.000Z", onDefaultBranch: false },
      { sha: B, at: "2026-12-01T00:00:00.000Z", onDefaultBranch: false },
    ] })).toHaveLength(2);
  });

  test("branch and transition identities require their own pre-cut witnesses", () => {
    const sessions = [facts("short", { commits: ["abcdef1"] }), facts("full", { commits: [A] })];
    const repositories = (at: string): ForgeFacts[] => [
      { prs: [], flags: [], commits: [], branches: [{ ...branch("review/dated", A), tipAt: at }] },
      { prs: [], flags: [], commits: [{ sha: sha("f"), at: "2026-12-01T00:00:00.000Z", onDefaultBranch: false, revertedBy: A, revertedAt: at }] },
      { prs: [], flags: [], commits: [{ sha: sha("f"), at: "2026-12-01T00:00:00.000Z", onDefaultBranch: false, transitions: [{ kind: "landed", by: A, at }] }] },
    ];
    for (const at of [cut, "2026-12-01T00:00:00.000Z", "2026-10-01T10:30:00.000Z", "2026-11-01T00:30:00+01:00"])
      for (const repository of repositories(at)) {
        const features = buildFeatures(sessions, { asOf: cut, forge: repository });
        expect(features).toHaveLength(Date.parse(at) < Date.parse(cut) ? 1 : 2);
      }
  });

  test("PR lists and integration identities need dated pre-cut evidence", () => {
    const sessions = [facts("short", { commits: ["abcdef1"] }), facts("full", { commits: [A] })];
    const openedAt = "2026-10-01T00:00:00.000Z";
    const repositories = (at: string | null): ForgeFacts[] => [
      { flags: [], branches: [], commits: [], prs: [{ ref: "https://github.com/example/widgets/pull/1", state: "merged", at: openedAt, mergedAt: at, commits: [A] }] },
      { flags: [], branches: [], commits: [], prs: [{ ref: "https://github.com/example/widgets/pull/1", state: "merged", at: openedAt, mergedAt: at, mergeCommit: A }] },
      { flags: [], prs: [], commits: [{ sha: sha("f"), at: openedAt, onDefaultBranch: true, defaultAt: at, mergedBy: A }] },
      { flags: [], prs: [], commits: [], branches: [{ name: "review/landed", landed: true, landedAt: at, tipAt: "2026-12-01T00:00:00.000Z", landedBy: A }] },
      { flags: [], prs: [], commits: [], branches: [{ name: "review/landed", landed: true, landedAt: at, tipAt: "2026-12-01T00:00:00.000Z", landedBy: sha("f"), landedMerge: A }] },
    ];
    for (const at of [null, cut, "2026-12-01T00:00:00.000Z", "2026-10-01T10:30:00.000Z", "2026-11-01T00:30:00+01:00"])
      for (const repository of repositories(at)) {
        const features = buildFeatures(sessions, { asOf: cut, forge: repository });
        expect(features).toHaveLength(at !== null && Date.parse(at) < Date.parse(cut) ? 1 : 2);
      }
  });

  test("a uniquely resolved abbreviation links by the full forge identity", () => {
    const unique = { ...forge, branches: [], commits: [{ sha: A, at: "2026-10-01T10:30:00.000Z", onDefaultBranch: false }] };
    const features = buildFeatures([facts("short", { commits: ["abcdef1"] }), facts("full", { commits: [A] })], { asOf: cut, forge: unique });
    expect(features).toHaveLength(1);
    expect(features[0]!.links).toHaveLength(1);
    expect(features[0]!.links[0]).toMatchObject({ signal: "commit", value: A });
  });

  test("ambiguous prefixes grant neither commit nor PR credit; full hashes and unique prefixes do", () => {
    const landed = { sha: A, at: "2026-10-01T10:30:00.000Z", onDefaultBranch: true };
    const pr = (ref: string, id: string) => ({ ref, state: "merged" as const, at: "2026-10-01T10:30:00.000Z", mergedAt: "2026-10-02T00:00:00.000Z", commits: [id] });
    const prs = [pr("https://github.com/example/widgets/pull/1", A), pr("https://github.com/example/widgets/pull/2", B)];
    expect(deriveState([commit("abcdef1")], { ...forge, commits: [landed], prs }, cut).basis).toBe("analysis");
    expect(deriveState([commit("abcdef1")], { prs, flags: [], commits: [] }, cut).basis).toBe("analysis");
    // Older forge files may contain abbreviations too; without a full identity they cannot resolve one.
    expect(deriveState([commit("abcdef1")], { prs: [], flags: [], commits: [{ ...landed, sha: "abcdef1" }] }, cut).basis).toBe("analysis");
    expect(deriveState([commit("abcdef1")], { prs: [], flags: [], commits: [landed, { ...landed, sha: B, onDefaultBranch: false }] }, cut).basis).toBe("analysis");
    expect(deriveState([commit(B)], { ...forge, commits: [landed], prs: [] }, cut).basis).toBe("analysis");
    expect(deriveState([commit(A)], { ...forge, commits: [landed], prs: [] }, cut)).toMatchObject({ state: "shipped", basis: "forge" });
    for (const ref of [A, "abcdef10"]) {
      const state = deriveState([commit(ref)], { ...forge, prs }, cut);
      expect(state).toMatchObject({ state: "shipped", basis: "forge" });
      expect(state.reason).toContain("pull/1");
      expect(state.reason).not.toContain("pull/2");
    }
    expect(deriveState([commit("abcdef1")], { prs: [prs[0]!], flags: [], commits: [] }, cut).basis).toBe("forge");
  });

  test("base filtering never drops an ambiguous abbreviation or a built alias of the same commit", () => {
    const base = { ...forge, commits: [{ sha: A, at: "2026-09-30T00:00:00.000Z", onDefaultBranch: true }] };
    expect(withoutBaseCommits(facts("s", { commits: ["abcdef1", A, B] }), base).keys.commits).toEqual(["abcdef1", B]);
    const made = { ...commit("abcdef10"), keys: { ...facts("s").keys, commits: [A] } };
    expect(withoutBaseCommits(made, base).keys.commits).toEqual([A]);
  });
});

describe("family links", () => {
  test("a parent and its few children are one feature", () => {
    const { groups, links } = linkSessions([facts("lead"), facts("child1", { parents: ["lead"] }), facts("child2", { parents: ["lead"] }), facts("other")]);
    expect(groupOf(groups, "child1")).toEqual(["child1", "child2", "lead"]);
    expect(groupOf(groups, "other")).toEqual(["other"]);
    expect(links.every((l) => l.signal === "family")).toBe(true);
  });
  test("siblings link without the parent in the corpus", () => {
    const { groups } = linkSessions([facts("c1", { parents: ["gone"] }), facts("c2", { parents: ["gone"] })]);
    expect(groupOf(groups, "c1")).toEqual(["c1", "c2"]);
  });
  test("a lead with more children than the fanout bound links none of them", () => {
    const kids = Array.from({ length: DEFAULT_LINK_PARAMS.maxKeyFanout + 1 }, (_, i) => facts(`k${i}`, { parents: ["lead"] }));
    const { groups } = linkSessions([facts("lead"), ...kids]);
    expect(groups.length).toBe(kids.length + 1);
  });
  test("a family key never crosses sources", () => {
    const codex = { ...facts("c2", { parents: ["p"] }), source: "codex" };
    const { groups } = linkSessions([facts("c1", { parents: ["p"] }), codex]);
    expect(groups.length).toBe(2);
  });
});

describe("coordinator caps", () => {
  test("a session naming more branches than the cap does not bridge features", () => {
    const lander = facts("lander", { branches: ["feat/a", "feat/b", "feat/c", "feat/d", "feat/e"] });
    const { groups } = linkSessions([facts("a", { branches: ["feat/a"] }), facts("b", { branches: ["feat/b"] }), lander]);
    expect(groups.length).toBe(3);
  });
  test("at the cap, branches still link", () => {
    const s = facts("s", { branches: ["feat/a", "feat/b", "feat/c", "feat/d"] });
    const { groups } = linkSessions([facts("a", { branches: ["feat/a"] }), s]);
    expect(groupOf(groups, "a")).toEqual(["a", "s"]);
  });
  test("a session naming more commits than the cap does not link on commits", () => {
    const commits = Array.from({ length: DEFAULT_LINK_PARAMS.maxSessionCommits + 1 }, (_, i) => "abcdef1" + String(i).repeat(33));
    const many = facts("many", { commits });
    const { groups } = linkSessions([facts("x", { commits: [commits[0]!] }), many]);
    expect(groups.length).toBe(2);
  });
  test("unresolved abbreviations still count toward the commit cap after forge resolution", () => {
    const A = sha("a");
    const many = facts("many", { commits: [A, "b1b2c3d", "c1b2c3d", "d1b2c3d", "e1b2c3d"] });
    const forge = { prs: [], flags: [], commits: [{ sha: A, at: "2026-10-01T10:30:00.000Z", onDefaultBranch: false }] };
    expect(buildFeatures([facts("x", { commits: [A] }), many], { forge, asOf: "2026-11-01T00:00:00.000Z" })).toHaveLength(2);
  });
});

describe("branchStem", () => {
  test("review rounds share a stem; a truncated name never links", () => {
    expect(branchStem("review/fix-clock-r2")).toBe("review/fix-clock");
    expect(branchStem("review/fix-clock-v3")).toBe("review/fix-clock");
    expect(branchStem("review/fix-clock")).toBe("review/fix-clock");
    expect(branchStem("review/fix-clock-246a")).toBe("review/fix-clock-246a");
    expect(branchStem("release/schema-")).toBeNull();
    const { groups } = linkSessions([facts("r1", { branches: ["review/x-r1"] }), facts("r2", { branches: ["review/x-r2"] }), facts("t", { branches: ["release/schema-"] }), facts("t2", { branches: ["release/schema-"] })]);
    expect(groupOf(groups, "r1")).toEqual(["r1", "r2"]);
    expect(groupOf(groups, "t")).toEqual(["t"]);
  });
});

describe("mentioned commits", () => {
  const ev = { source: "claude", sessionId: "s", refId: "r", kind: "tool", at: null };
  test("the as-of cut: a built commit follows its time, a mentioned one is known once the session ended", () => {
    const late = { id: "b", kind: "commit" as const, what: "commit", ref: "bbbbbbb", at: "2026-10-01T10:30:00.000Z", session: { source: "claude", sessionId: "s" }, outcomeId: null, evidence: [ev] };
    const f = facts("s", { commits: ["aaaaaaa", "bbbbbbb"] }, "2026-10-01T10:00:00.000Z", [late]);
    expect(factsAsOf(f, "2026-10-01T10:20:00.000Z")!.keys.commits).toEqual([]);
    expect(factsAsOf(f, "2026-10-01T10:45:00.000Z")!.keys.commits).toEqual(["bbbbbbb"]);
    expect(factsAsOf(f, "2026-10-02T00:00:00.000Z")!.keys.commits).toEqual(["aaaaaaa", "bbbbbbb"]);
  });
  test("a commit already on the default branch when the session started is its base, not its work", () => {
    const forge: ForgeFacts = { prs: [], flags: [], commits: [
      { sha: sha("1"), at: "2026-09-30T00:00:00.000Z", onDefaultBranch: true },
      { sha: sha("2"), at: "2026-10-01T10:30:00.000Z", onDefaultBranch: true },
    ] };
    const f = facts("s", { commits: ["1111111", "2222222", "3333333"] });
    expect(withoutBaseCommits(f, forge).keys.commits).toEqual(["2222222", "3333333"]);
    // Two reviews cut from one main tip stay apart.
    const built = buildFeatures([facts("r1", { commits: ["1111111"] }), facts("r2", { commits: ["1111111"] })], { asOf: "2026-11-01T00:00:00.000Z", forge });
    expect(built.length).toBe(2);
  });
  test("a reviewed commit names its branch when at most two branches hold it", () => {
    const forge: ForgeFacts = { prs: [], flags: [], commits: [], branches: [
      { name: "review/x", landed: false, landedAt: null, tipAt: "2026-10-01T00:00:00.000Z", commits: [sha("a")] },
      { name: "review/y", landed: false, landedAt: null, tipAt: "2026-10-01T00:00:00.000Z", commits: [sha("b")] },
      { name: "review/z", landed: false, landedAt: null, tipAt: "2026-10-01T00:00:00.000Z", commits: [sha("b")] },
      { name: "review/w", landed: false, landedAt: null, tipAt: "2026-10-01T00:00:00.000Z", commits: [sha("b")] },
    ] };
    expect(withCommitBranches(facts("s", { commits: ["aaaaaaaa"] }), forge, "2026-11-01T00:00:00.000Z").keys.branches).toEqual(["review/x"]);
    expect(withCommitBranches(facts("s", { commits: ["bbbbbbbb"] }), forge, "2026-11-01T00:00:00.000Z").keys.branches).toEqual([]);
    const built = buildFeatures([facts("pusher", { branches: ["review/x"] }), facts("reviewer", { commits: ["aaaaaaa"] })], { asOf: "2026-11-01T00:00:00.000Z", forge });
    expect(built.length).toBe(1);
  });
  test("forge branch commits are validated", () => {
    const base = { prs: [], commits: [], flags: [] };
    const branch = { name: "b/x", landed: false, landedAt: null, tipAt: "2026-10-01T00:00:00.000Z" };
    expect(() => parseForge({ ...base, branches: [{ ...branch, commits: [sha("a")] }] })).not.toThrow();
    expect(() => parseForge({ ...base, branches: [{ ...branch, commits: ["abc"] }] })).toThrow();
    expect(() => parseForge({ ...base, branches: [{ ...branch, commits: Array(201).fill(sha("a")) }] })).toThrow();
  });
});

describe("intent links", () => {
  const withText = (id: string, ask: string, startedAt = "2026-10-01T10:00:00.000Z", keys: Partial<LinkKeys> = {}) => {
    const f = facts(id, keys, startedAt);
    return { ...f, title: "", asked: [{ id: `${id}-a`, text: ask, quotes: [], at: startedAt, session: { source: "claude", sessionId: id }, outcomeId: null, evidence: [] }] };
  };
  const feature = [
    withText("w1", "Add the inflight lease to the ingest claim so a crashed worker releases its session lease", undefined, { branches: ["feat/lease"] }),
    withText("w2", "Inflight lease follow-up: expire the session lease on worker crash and log the lease release", undefined, { branches: ["feat/lease"] }),
  ];
  const other = [
    withText("o1", "Move the dashboard charts to the new palette and fix the legend colours", undefined, { branches: ["feat/palette"] }),
    withText("o2", "Palette dashboard follow-up: legend colours and chart contrast", undefined, { branches: ["feat/palette"] }),
  ];
  test("a session no key linked attaches to the group its asks describe; role words never decide", () => {
    const reviewer = withText("r", "Adversarially review the inflight lease release on worker crash and report findings");
    const { groups, links } = linkSessions([...feature, ...other, reviewer]);
    expect(groupOf(groups, "r")).toEqual(["r", "w1", "w2"]);
    expect(links.find((l) => l.signal === "intent")?.value).toMatch(/^similarity /u);
    // Only role words in common: no attachment.
    const generic = withText("g", "Adversarially review the commit diff and report findings and verdict");
    expect(groupOf(linkSessions([...feature, ...other, generic]).groups, "g")).toEqual(["g"]);
  });
  test("outside the time window, in another repository, or switched off: no attachment", () => {
    const late = withText("r", "Review the inflight lease release on worker crash", "2026-10-20T10:00:00.000Z");
    expect(groupOf(linkSessions([...feature, ...other, late]).groups, "r")).toEqual(["r"]);
    const elsewhere = { ...withText("r", "Review the inflight lease release on worker crash"), keys: { ...facts("r").keys, repo: "example/other" } };
    expect(groupOf(linkSessions([...feature, ...other, elsewhere]).groups, "r")).toEqual(["r"]);
    const off = linkSessions([...feature, ...other, withText("r", "Review the inflight lease release on worker crash")], { ...DEFAULT_LINK_PARAMS, intent: false });
    expect(groupOf(off.groups, "r")).toEqual(["r"]);
  });
  test("a session a key already linked is never moved by intent", () => {
    const keyed = withText("k", "Inflight lease worker crash session lease release", undefined, { branches: ["feat/palette"] });
    expect(groupOf(linkSessions([...feature, ...other, keyed]).groups, "k")).toEqual(["k", "o1", "o2"]);
  });
});
