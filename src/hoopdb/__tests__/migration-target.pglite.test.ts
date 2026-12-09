/**
 * The release target on the real migrator (runMigrations) in in-process PGlite:
 * steps after the target are held (never applied, never ledgered). A release that holds
 * steps is anchored to a real commit (target_sha) whose tree ends at the target, read
 * from the Git object database (release-target.ts) of temporary repositories built here.
 * Phase 2 runs this tree's verifiers, then target_sha's, and marks PASS for target_sha's
 * generation only after both sets pass, never for the full-tree one. A target_sha off the
 * release sha's first-parent chain (a non-ancestor or a merged side commit), an
 * abbreviated or unknown target_sha, a tree that does not end at the target or differs
 * from the prefix, a missing verifier, a manifest that drifted between plan and apply
 * or under the lock, a pending set or target generation other than the approved one,
 * an applied/unknown target or a plan without a target all refuse before any write.
 * The real-tree tests hold the current upstream tail on a full SELFHOSTED migrate,
 * anchored to a snapshot commit whose verifier files differ from this tree's, and check
 * readiness (schemaVerdict) and the 043700 G2 parity generation against a generation
 * computed independently from the snapshot's own files.
 */
import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { PGlite } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/index.js";
import { btree_gin } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/btree_gin.js";
import { pg_trgm } from "../../../packages/pipeline/node_modules/@electric-sql/pglite/dist/contrib/pg_trgm.js";
import {
  expectedSchema,
  generation,
  generationOfSteps,
  heldScope,
  migrationTargetSplit,
  plan,
  RELEASE_TREE,
  runMigrations,
  schemaStepDigests,
  type MigrationClient,
  type MigrationProfile,
  type ReleaseTargetBinding,
} from "../migrate.ts";
import { releaseAnchorBinding, releaseTargetBinding, requireTargetCommit, treeSchemaSteps, treeVerifiers, type ReleaseTargetAnchor } from "../release-target.ts";
import { createdSessionsFunctions, sessionsFunctionAclDrift } from "../migrate-guards.ts";
import { CONSUMER_RUNTIME_FUNCTIONS, RUNTIME_APPLICATION_FUNCTIONS } from "../migrate-guards.ts";
import { schemaVerdict, sessionsFunctionGateSql, type ExpectedSchema, type Transact } from "../../shared/db.ts";
import { SESSION_BOOTSTRAP_FILES } from "../session-bootstrap-chain.ts";
import { ALREADY_ROLLED_BACK_SQLSTATE, BACKEND_START_US, TXN_ID_EXPR, TXN_STATUS_SQL, witnessLockExpr, classifySurface, combinedRollbackSql, readRollbackState, releaseSurfaceViolations, ROLLBACK_SURFACE, SURFACE_CENSUS_SQL } from "../rollback-0007.ts";
import { runtimeRoleViolations } from "../migrate-guards.ts";

setDefaultTimeout(120_000);
const LOCAL: MigrationProfile = { mode: "local", shim: false, bootstrap: false, verify: true, runtimeRole: "postgres" };
const open: PGlite[] = [];
afterEach(async () => {
  await Promise.all(open.splice(0).map((db) => db.close()));
});
function client(db: PGlite, writes?: string[]): MigrationClient {
  return {
    async query<R>(text: string, params?: unknown[]) {
      if (writes && /^\s*(CREATE|ALTER|GRANT|REVOKE|INSERT|UPDATE|DELETE|DROP)\b/i.test(text)) writes.push(text);
      if (params?.length) return (await db.query<R>(text, params)) as { rows: R[] };
      const results = await db.exec(text);
      return { rows: (results.at(-1)?.rows ?? []) as R[] };
    },
  };
}
const dir = mkdtempSync(join(tmpdir(), "migration-target-"));
const step = (name: string, sql: string) => {
  const path = join(dir, name.replace(/[:/]/g, "_"));
  writeFileSync(path, sql);
  const table = /sessions\.(\w+)/.exec(sql)![1]!;
  // A real catalog sentinel: the step's table exists.
  const sentinel = { evidence: table, sql: `SELECT to_regclass('sessions.${table}') IS NOT NULL AS applied` };
  return { name, path, sentinel };
};
const u = (n: string) => `upstream:2099010100000${n}_t${n}.sql`;
const steps = [
  step(u("1"), "CREATE TABLE sessions.t1 (x int);"),
  step(u("2"), "CREATE TABLE sessions.t2 (x int);"),
  step(u("3"), "CREATE TABLE sessions.t3 (x int);"),
  step(u("4"), "CREATE TABLE sessions.t4 (x int);"),
  step("verify:probe", "CREATE TABLE IF NOT EXISTS sessions.verify_ran (x int);"),
];
const fresh = async () => {
  const db = new PGlite();
  open.push(db);
  return db;
};
const ledger = async (db: PGlite) =>
  (await db.query<{ name: string }>("SELECT name FROM sessions.__96bulls_migrations ORDER BY name")).rows.map((r) => r.name);
const marker = async (db: PGlite) =>
  (await db.query<{ generation: string; status: string }>("SELECT generation, status FROM sessions.__96bulls_role_validation")).rows;
const exists = async (db: PGlite, rel: string) =>
  (await db.query<{ r: string | null }>("SELECT to_regclass($1)::text AS r", [rel])).rows[0]!.r !== null;
const failure = (p: Promise<unknown>) => p.then(() => null, (e: { code?: string }) => e.code ?? "no_code");
/** Setup: ledger exactly these fixture steps (a run without a target over a subset; nothing held). */
const applyOnly = (db: PGlite, names: string[]) =>
  runMigrations(client(db), { profile: { ...LOCAL, verify: false }, steps: steps.filter((s) => names.includes(s.name)) });
const tables = async (db: PGlite, prefix: string) =>
  (await db.query<{ t: string }>("SELECT tablename AS t FROM pg_tables WHERE schemaname = 'sessions' AND tablename LIKE $1 ORDER BY 1", [`${prefix}%`])).rows.map((r) => r.t);

// ---- Temporary Git repositories (the object database release-target.ts reads) --------

const REPO_ROOT = join(import.meta.dir, "../../..");
const sha256 = (text: string) => createHash("sha256").update(text).digest("hex");
// Independent of migrate.ts: the generation algorithm, spelled out, over [name, text].
const independentGeneration = (parts: [string, string][]) =>
  sha256(JSON.stringify(parts.map(([name, text]) => [name, sha256(text)])));
const VERIFY_NAMES = [
  "verify:session_directory_search_worker",
  "verify:session_token_verifier",
  "verify:session_ingest_seeder",
  "verify:session_ingest",
  "verify:canonical_project_events",
  "verify:acquisition_installer",
  "verify:buffered_search_feed_runtime",
];
const git = (repo: string, ...args: string[]) =>
  execFileSync(
    "git",
    ["-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", ...args],
    { encoding: "utf8" },
  ).trim();
/** A new repository and a commit helper (path -> content; null removes the file). */
const newRepo = () => {
  const repo = mkdtempSync(join(tmpdir(), "release-target-repo-"));
  git(repo, "init", "-q", "-b", "main");
  const commit = (files: Record<string, string | null>, message = "c") => {
    for (const [path, content] of Object.entries(files)) {
      const abs = join(repo, path);
      if (content === null) rmSync(abs);
      else {
        mkdirSync(dirname(abs), { recursive: true });
        writeFileSync(abs, content);
      }
    }
    git(repo, "add", "-A");
    git(repo, "commit", "-q", "--allow-empty", "-m", message);
    return git(repo, "rev-parse", "HEAD");
  };
  return { repo, commit };
};
const code = (f: () => unknown) => {
  try {
    f();
    return null;
  } catch (e) {
    return (e as { code?: string }).code ?? "no_code";
  }
};
const bindingOf = (a: ReleaseTargetAnchor): ReleaseTargetBinding => ({
  targetSha: a.targetSha,
  manifestDigest: a.manifestDigest,
  verifiers: a.verifiers,
});

// ---- Fixture tree in Git ---------------------------------------------------------------

const UPSTREAM_DIR = RELEASE_TREE.lanes[0].dir;
const fileOf = (name: string) => `${UPSTREAM_DIR}/${name.slice("upstream:".length)}`;
const contentOf = (name: string) => readFileSync(steps.find((s) => s.name === name)!.path, "utf8");
/** Seven verifier files (RELEASE_TREE paths); each creates sessions.<tag>_<i>; failAt fails. */
const verifierFiles = (tag: string, failAt = -1) =>
  Object.fromEntries(
    RELEASE_TREE.verifiers.map((v, i) => [
      v.path,
      i === failAt ? "SELECT 1/0;" : `CREATE TABLE IF NOT EXISTS sessions.${tag}_${i} (x int);`,
    ]),
  );
const verifierTexts = (files: Record<string, string>) =>
  RELEASE_TREE.verifiers.map((v, i) => [VERIFY_NAMES[i]!, files[v.path]!] as [string, string]);
/**
 * main: A (u1, u2; verifiers "ta") -> B (+u3; verifiers "tf", the 6th fails) -> R (+u4;
 * verifiers "tr"), the release commit. C is a side commit on A, not an ancestor of R.
 */
const fx = newRepo();
const taFiles = verifierFiles("ta");
const A = fx.commit({ [fileOf(u("1"))]: contentOf(u("1")), [fileOf(u("2"))]: contentOf(u("2")), ...taFiles }, "A");
const B = fx.commit({ [fileOf(u("3"))]: contentOf(u("3")), ...verifierFiles("tf", 5) }, "B");
const R = fx.commit({ [fileOf(u("4"))]: contentOf(u("4")), ...verifierFiles("tr") }, "R");
git(fx.repo, "checkout", "-q", "-b", "side", A);
const C = fx.commit({ "unrelated.txt": "x" }, "C");
git(fx.repo, "checkout", "-q", "main");

/** The on-disk prefix: [name, sha256] of the fixture schema steps that are not held. */
const fixturePrefix = (held: string[], from = steps) =>
  from
    .filter((s) => s.name.startsWith("upstream:") && !held.includes(s.name))
    .map((s) => [s.name, sha256(readFileSync(s.path, "utf8"))] as [string, string]);
const anchor = (targetSha: string, target: string, held: string[], from = steps, repo = fx.repo, releaseSha = R) =>
  releaseTargetBinding({ repo, releaseSha, targetSha, target, prefix: fixturePrefix(held, from) });

test("steps after the target are held: never applied or ledgered; both verifier sets run and PASS binds target_sha's generation only", async () => {
  const db = await fresh();
  const gen = await generation();
  const a = anchor(A, u("2"), [u("3"), u("4")]);
  // Non-circular: commit A's generation from the texts committed there, not from the
  // release tree (whose verifier files differ).
  const fromA = independentGeneration([[u("1"), contentOf(u("1"))], [u("2"), contentOf(u("2"))], ...verifierTexts(taFiles)]);
  expect(a.targetGeneration).toBe(fromA);
  expect(a.targetGeneration).not.toBe(gen);
  expect(a.targetGeneration).not.toBe(await generationOfSteps(steps.filter((s) => s.name === u("1") || s.name === u("2"))));
  const first = await runMigrations(client(db), {
    profile: LOCAL, steps, target: u("2"), expectedPending: [u("1"), u("2")],
    targetGeneration: a.targetGeneration, targetBinding: bindingOf(a),
  });
  expect(first).toEqual({ applied: 2, skipped: 0, held: [u("3"), u("4")] });
  expect(await ledger(db)).toEqual([u("1"), u("2")]);
  expect(await exists(db, "sessions.t3")).toBe(false);
  expect(await exists(db, "sessions.t4")).toBe(false);
  // This tree's verifier, then all seven of target_sha's.
  expect(await exists(db, "sessions.verify_ran")).toBe(true);
  expect(await tables(db, "ta_")).toEqual(RELEASE_TREE.verifiers.map((_, i) => `ta_${i}`));
  expect(await marker(db)).toEqual([{ generation: a.targetGeneration, status: "pass" }]);
  // The next release targets the tail: nothing held, no binding, generation() unchanged.
  const second = await runMigrations(client(db), { profile: LOCAL, steps, target: u("4"), expectedPending: [u("3"), u("4")], targetGeneration: gen });
  expect(second).toEqual({ applied: 2, skipped: 2, held: [] });
  expect(await ledger(db)).toEqual([u("1"), u("2"), u("3"), u("4")]);
  expect(await marker(db)).toEqual([{ generation: gen, status: "pass" }]);
});

test("condition (6), protected anchor: phase 2 runs target_sha's verifiers from the anchor commit's own objects and PASS binds the anchor generation only; held steps stay unledgered", async () => {
  // Anchor D off main at A: A's steps, verifiers at the release sha's bytes ("tr"); the
  // tip of release/schema-<u2 slot> in the release namespace. Not on main's history.
  git(fx.repo, "checkout", "-q", "-b", "anchor-d", A);
  const trFiles = verifierFiles("tr");
  const D = fx.commit(trFiles, "D");
  git(fx.repo, "checkout", "-q", "main");
  git(fx.repo, "update-ref", "refs/remotes/origin/release/schema-000002", D);
  try {
    const held = [u("3"), u("4")];
    const a = releaseAnchorBinding({ repo: fx.repo, releaseSha: R, targetSha: D, target: u("2"), prefix: fixturePrefix(held) });
    const fromD = independentGeneration([[u("1"), contentOf(u("1"))], [u("2"), contentOf(u("2"))], ...verifierTexts(trFiles)]);
    expect(a.targetSha).toBe(D);
    expect(a.targetGeneration).toBe(fromD);
    expect(a.targetGeneration).not.toBe(anchor(A, u("2"), held).targetGeneration);
    const db = await fresh();
    const gen = await generation();
    expect(a.targetGeneration).not.toBe(gen);
    const run = await runMigrations(client(db), {
      profile: LOCAL, steps, target: u("2"), expectedPending: [u("1"), u("2")],
      targetGeneration: a.targetGeneration, targetBinding: bindingOf(a),
    });
    expect(run).toEqual({ applied: 2, skipped: 0, held });
    expect(await ledger(db)).toEqual([u("1"), u("2")]);
    expect(await exists(db, "sessions.t3")).toBe(false);
    expect(await exists(db, "sessions.t4")).toBe(false);
    // D's seven verifiers ran (its "tr" texts), not A's.
    expect(await tables(db, "tr_")).toEqual(RELEASE_TREE.verifiers.map((_, i) => `tr_${i}`));
    expect(await tables(db, "ta_")).toEqual([]);
    expect(await marker(db)).toEqual([{ generation: a.targetGeneration, status: "pass" }]);
    // The same commit without its ref is refused.
    git(fx.repo, "update-ref", "-d", "refs/remotes/origin/release/schema-000002");
    expect(code(() => releaseAnchorBinding({ repo: fx.repo, releaseSha: R, targetSha: D, target: u("2"), prefix: fixturePrefix(held) }))).toBe(
      "release_anchor_ref_missing",
    );
  } finally {
    git(fx.repo, "update-ref", "-d", "refs/remotes/origin/release/schema-000002");
  }
});

test("target_sha: abbreviated, unknown, missing from a shallow clone, not on the first-parent chain, not ending at the target, differing steps or a missing verifier refuse", () => {
  const held = [u("3"), u("4")];
  expect(code(() => anchor(A.slice(0, 12), u("2"), held))).toBe("release_target_sha_invalid");
  expect(code(() => anchor(A.toUpperCase(), u("2"), held))).toBe("release_target_sha_invalid");
  expect(code(() => anchor("HEAD", u("2"), held))).toBe("release_target_sha_invalid");
  expect(code(() => anchor(`${A}\n`, u("2"), held))).toBe("release_target_sha_invalid");
  expect(code(() => anchor("0".repeat(40), u("2"), held))).toBe("release_target_sha_unknown");
  // A tree or blob id is not a commit.
  expect(code(() => anchor(git(fx.repo, "rev-parse", `${A}^{tree}`), u("2"), held))).toBe("release_target_sha_unknown");
  // Missing object: a shallow clone of R lacks A (fail closed, never a fetch).
  const shallow = mkdtempSync(join(tmpdir(), "release-target-shallow-"));
  execFileSync("git", ["clone", "-q", "--depth", "1", "--branch", "main", `file://${fx.repo}`, shallow]);
  expect(code(() => requireTargetCommit(shallow, R, A))).toBe("release_target_sha_unknown");
  expect(code(() => anchor(A, u("2"), held, steps, shallow))).toBe("release_target_sha_unknown");
  // C ends at u2 as well but is not an ancestor of the release commit R at all.
  expect(code(() => requireTargetCommit(fx.repo, R, C))).toBe("release_target_sha_not_ancestor");
  expect(code(() => anchor(C, u("2"), held))).toBe("release_target_sha_not_ancestor");
  // Tail mismatch: B's tree has u3 after u2; A's tree has no u3.
  expect(code(() => anchor(B, u("2"), held))).toBe("release_target_tail");
  expect(code(() => anchor(A, u("3"), [u("4")]))).toBe("release_target_tail");
  // Tree mismatch: the prefix's u2 differs from A's, or the prefix has an extra step.
  const drifted = fixturePrefix(held).map(([n, d]) => [n, n === u("2") ? sha256("other") : d] as [string, string]);
  expect(code(() => releaseTargetBinding({ repo: fx.repo, releaseSha: R, targetSha: A, target: u("2"), prefix: drifted }))).toBe("release_target_tree_mismatch");
  const extra: [string, string][] = [["upstream:20990101000000_t0.sql", sha256("x")], ...fixturePrefix(held)];
  expect(code(() => releaseTargetBinding({ repo: fx.repo, releaseSha: R, targetSha: A, target: u("2"), prefix: extra }))).toBe("release_target_tree_mismatch");
  // A verifier file absent at target_sha.
  const g = newRepo();
  const partial: Record<string, string | null> = verifierFiles("tg");
  delete partial[RELEASE_TREE.verifiers[3]!.path];
  const G = g.commit({ [fileOf(u("1"))]: contentOf(u("1")), [fileOf(u("2"))]: contentOf(u("2")), ...partial });
  const G2 = g.commit({ [fileOf(u("3"))]: contentOf(u("3")) });
  expect(code(() => anchor(G, u("2"), held, steps, g.repo, G2))).toBe("release_target_verifier_missing");
  // The release commit itself is a valid target only when its tree ends at the target.
  expect(requireTargetCommit(fx.repo, R, R)).toBeUndefined();
  expect(anchor(R, u("4"), []).targetSha).toBe(R);
});

test("target_sha: a side commit merged into the release (an ancestor via a second parent) with identical schema and verifier bytes is refused; its first-parent twin is accepted", () => {
  // main: P (u1, u2; verifiers "tp") -> Q (+u3) -> M (merge of S, first parent Q) -> R2 (+u4).
  // side: S on P changes only non-schema application bytes, so its schema steps and 7
  // verifier files equal P's exactly. S is an ancestor of R2, but only via M's second
  // parent: it does not carry the release's main/CI provenance.
  const m = newRepo();
  const tpFiles = verifierFiles("tp");
  const P = m.commit({ [fileOf(u("1"))]: contentOf(u("1")), [fileOf(u("2"))]: contentOf(u("2")), "app.ts": "main\n", ...tpFiles }, "P");
  const Q = m.commit({ [fileOf(u("3"))]: contentOf(u("3")) }, "Q");
  git(m.repo, "checkout", "-q", "-b", "side", P);
  const S = m.commit({ "app.ts": "side branch application bytes\n" }, "S");
  git(m.repo, "checkout", "-q", "main");
  git(m.repo, "merge", "-q", "--no-ff", "-m", "M", S);
  const M = git(m.repo, "rev-parse", "HEAD");
  const R2 = m.commit({ [fileOf(u("4"))]: contentOf(u("4")) }, "R2");
  // Premises: S is an ancestor of R2 (merge-base agrees), M's second parent is S, and S's
  // schema steps and verifier bytes equal P's (the manifest alone cannot tell them apart).
  expect(git(m.repo, "rev-parse", `${M}^2`)).toBe(S);
  expect(git(m.repo, "rev-parse", `${M}^1`)).toBe(Q);
  git(m.repo, "merge-base", "--is-ancestor", S, R2);
  expect(treeSchemaSteps(m.repo, S)).toEqual(treeSchemaSteps(m.repo, P));
  expect(treeVerifiers(m.repo, S)).toEqual(treeVerifiers(m.repo, P));
  expect(git(m.repo, "rev-parse", `${S}^{tree}`)).not.toBe(git(m.repo, "rev-parse", `${P}^{tree}`));
  const held = [u("3"), u("4")];
  // Refused: S is not on R2's first-parent chain.
  expect(code(() => requireTargetCommit(m.repo, R2, S))).toBe("release_target_sha_not_ancestor");
  expect(code(() => anchor(S, u("2"), held, steps, m.repo, R2))).toBe("release_target_sha_not_ancestor");
  let message = "";
  try {
    requireTargetCommit(m.repo, R2, S);
  } catch (e) {
    message = (e as Error).message;
  }
  expect(message).toContain("first-parent chain");
  // Accepted: P (same schema and verifier bytes) is on the first-parent chain, as are Q,
  // the merge commit M itself and the release commit R2.
  const p = anchor(P, u("2"), held, steps, m.repo, R2);
  expect(p.targetSha).toBe(P);
  expect(p.manifest.steps).toEqual(treeSchemaSteps(m.repo, S));
  for (const ok of [P, Q, M, R2]) expect(requireTargetCommit(m.repo, R2, ok)).toBeUndefined();
  // S as its own release sha: S itself and P (S's first parent) are accepted.
  expect(requireTargetCommit(m.repo, S, S)).toBeUndefined();
  expect(requireTargetCommit(m.repo, S, P)).toBeUndefined();
  // A later main commit is not on an earlier release's chain.
  expect(code(() => requireTargetCommit(m.repo, Q, R2))).toBe("release_target_sha_not_ancestor");
});

test("per-lane tail: an upstream target is accepted with 96bulls lane steps after it in the same tree; a later upstream step refuses", () => {
  // Already-applied steps of the other lane may follow the target: they are part of the
  // manifest (the prefix comparison binds them). Only the target's own lane must end at
  // the target; held steps (either lane) are absent from the prefix and so from the tree.
  const OURS_DIR = RELEASE_TREE.lanes[1].dir;
  const ours = "96bulls:0001_lane_two.sql";
  const oursSql = "CREATE TABLE sessions.lane_two (x int);";
  const l = newRepo();
  const X = l.commit({
    [fileOf(u("1"))]: contentOf(u("1")), [fileOf(u("2"))]: contentOf(u("2")),
    [`${OURS_DIR}/0001_lane_two.sql`]: oursSql, ...verifierFiles("tx"),
  }, "X");
  const Y = l.commit({ [fileOf(u("3"))]: contentOf(u("3")) }, "Y");
  const R3 = l.commit({ [fileOf(u("4"))]: contentOf(u("4")) }, "R3");
  const prefix = [...fixturePrefix([u("3"), u("4")]), [ours, sha256(oursSql)] as [string, string]];
  const bind = (targetSha: string) =>
    releaseTargetBinding({ repo: l.repo, releaseSha: R3, targetSha, target: u("2"), prefix });
  // Accepted: the 96bulls step follows the upstream target in X's tree and in the manifest.
  const x = bind(X);
  expect(x.manifest.steps.map(([n]) => n)).toEqual([u("1"), u("2"), ours]);
  expect(x.manifest.steps.at(-1)![0]).toBe(ours);
  // Refused: Y has a later upstream (same-lane) step u3 after the target.
  expect(code(() => bind(Y))).toBe("release_target_tail");
  // Refused: the 96bulls step bound by the manifest differs (drifted other-lane bytes).
  const drifted = prefix.map(([n, d]) => [n, n === ours ? sha256("other") : d] as [string, string]);
  expect(code(() => releaseTargetBinding({ repo: l.repo, releaseSha: R3, targetSha: X, target: u("2"), prefix: drifted }))).toBe("release_target_tree_mismatch");
});

test("held steps need the binding; a wrong generation, a drifted or replayed binding, or no in-process verifiers refuse before any write", async () => {
  const db = await fresh();
  await applyOnly(db, [u("1")]);
  const ledgerBefore = await ledger(db);
  const markerBefore = await marker(db);
  const full = await generation();
  const a = anchor(B, u("3"), [u("4")]);
  const right = a.targetGeneration;
  const ok = bindingOf(a);
  const pend = { target: u("3"), expectedPending: [u("2"), u("3")] };
  // Verifier drift: SQL that no longer matches its digest, or a re-digested other set.
  const otherSql = ok.verifiers.map((v, i) => (i === 2 ? { ...v, sql: `${v.sql}\n-- drift` } : v));
  const otherSet = otherSql.map((v) => ({ ...v, sha256: sha256(v.sql) }));
  for (const [opts, expected] of [
    [{ ...pend, targetGeneration: right }, "release_target_binding_required"],
    [{ ...pend }, "release_target_binding_required"],
    // The full-tree generation while steps are held: never accepted as the target.
    [{ ...pend, targetGeneration: full, targetBinding: ok }, "release_target_generation_changed"],
    // "This tree without the held steps" (this tree's verifiers): not target_sha's.
    [{ ...pend, targetGeneration: await generationOfSteps(steps.filter((s) => s.name.startsWith("upstream:") && s.name !== u("4"))), targetBinding: ok }, "release_target_generation_changed"],
    [{ ...pend, targetGeneration: right.toUpperCase(), targetBinding: ok }, "release_target_generation_changed"],
    [{ ...pend, targetGeneration: "", targetBinding: ok }, "release_target_generation_changed"],
    [{ targetGeneration: right }, "release_target_required"],
    [{ targetBinding: ok }, "release_target_required"],
    [{ ...pend, targetGeneration: right, targetBinding: { ...ok, verifiers: otherSql } }, "release_target_manifest_changed"],
    [{ ...pend, targetGeneration: right, targetBinding: { ...ok, verifiers: otherSet } }, "release_target_manifest_changed"],
    [{ ...pend, targetGeneration: right, targetBinding: { ...ok, verifiers: ok.verifiers.slice(1) } }, "release_target_manifest_changed"],
    [{ ...pend, targetGeneration: right, targetBinding: { ...ok, verifiers: [...ok.verifiers].reverse() } }, "release_target_manifest_changed"],
    // Plan-vs-apply drift: the approved digest belongs to another target commit or target.
    [{ ...pend, targetGeneration: right, targetBinding: { ...ok, targetSha: A } }, "release_target_manifest_changed"],
    [{ ...pend, targetGeneration: right, targetBinding: { ...ok, manifestDigest: anchor(A, u("2"), [u("3"), u("4")]).manifestDigest } }, "release_target_manifest_changed"],
  ] as const) {
    const writes: string[] = [];
    let gate = false;
    expect(
      await failure(runMigrations(client(db, writes), { profile: LOCAL, steps, ...opts, beforeWrite: async () => { gate = true; } })),
    ).toBe(expected);
    expect(writes).toEqual([]);
    expect(gate).toBe(false);
  }
  // A binding needs this tree's in-process phase 2 (verify off: refused).
  const noVerify = steps.filter((s) => !s.name.startsWith("verify:"));
  expect(await failure(runMigrations(client(db), { profile: { ...LOCAL, verify: false }, steps: noVerify, ...pend, targetBinding: ok }))).toBe("release_target_verify_required");
  expect(await ledger(db)).toEqual(ledgerBefore);
  expect(await marker(db)).toEqual(markerBefore);
});

test("manifest drift: a prefix file changed after the plan refuses at the apply recompute and under the lock, before any write", async () => {
  // A private copy of the fixture steps, so the drift does not leak into other tests.
  const copyDir = mkdtempSync(join(tmpdir(), "migration-target-drift-"));
  const mine = steps.map((s) => {
    const path = join(copyDir, s.name.replace(/[:/]/g, "_"));
    writeFileSync(path, readFileSync(s.path, "utf8"));
    return { ...s, path };
  });
  const planned = anchor(A, u("2"), [u("3"), u("4")], mine);
  // The on-disk u2 changes after the plan (e.g. a different checkout at apply).
  writeFileSync(mine[1]!.path, "CREATE TABLE sessions.t2 (x int, y int);");
  // Apply-time recompute (the database job, before connecting): A's tree no longer
  // equals the prefix.
  expect(code(() => anchor(A, u("2"), [u("3"), u("4")], mine))).toBe("release_target_tree_mismatch");
  // Under the lock (the migrator recomputes the manifest from the steps it would run).
  const db = await fresh();
  const writes: string[] = [];
  let gate = false;
  expect(
    await failure(runMigrations(client(db, writes), {
      profile: LOCAL, steps: mine, target: u("2"), expectedPending: [u("1"), u("2")],
      targetGeneration: planned.targetGeneration, targetBinding: bindingOf(planned),
      beforeWrite: async () => { gate = true; },
    })),
  ).toBe("release_target_manifest_changed");
  expect(writes).toEqual([]);
  expect(gate).toBe(false);
  expect(await exists(db, "sessions.__96bulls_migrations")).toBe(false);
});

test("target_sha's verifiers fail after this tree's pass: the marker stays pending for the target generation, never PASS", async () => {
  const db = await fresh();
  const b = anchor(B, u("3"), [u("4")]);
  const err = await failure(runMigrations(client(db), {
    profile: LOCAL, steps, target: u("3"), expectedPending: [u("1"), u("2"), u("3")],
    targetGeneration: b.targetGeneration, targetBinding: bindingOf(b),
  }));
  expect(err).not.toBeNull();
  expect(await ledger(db)).toEqual([u("1"), u("2"), u("3")]);
  expect(await exists(db, "sessions.t4")).toBe(false);
  // This tree's verifier passed, then target_sha's ran in order up to the failing one.
  expect(await exists(db, "sessions.verify_ran")).toBe(true);
  expect(await tables(db, "tf_")).toEqual(["tf_0", "tf_1", "tf_2", "tf_3", "tf_4"]);
  expect(await marker(db)).toEqual([{ generation: b.targetGeneration, status: "pending" }]);
});

test("nothing held but target_sha's verifiers differ from this tree's: refused before any write", async () => {
  const db = await fresh();
  // R's tree ends at u4 (nothing held) but its verifiers are not this tree's.
  const r = anchor(R, u("4"), []);
  const writes: string[] = [];
  expect(await failure(runMigrations(client(db, writes), { profile: LOCAL, steps, target: u("4"), targetBinding: bindingOf(r) }))).toBe("release_target_generation_changed");
  expect(writes).toEqual([]);
});

test("a pending set other than the approved one refuses under the lock before any write", async () => {
  const db = await fresh();
  await applyOnly(db, [u("1")]);
  const ledgerBefore = await ledger(db);
  const markerBefore = await marker(db);
  for (const expectedPending of [[u("2")], [u("1"), u("2")], [u("2"), u("3"), u("4")], [u("3"), u("2")], [u("3")], []]) {
    const writes: string[] = [];
    let gate = false;
    expect(
      await failure(
        runMigrations(client(db, writes), {
          profile: LOCAL,
          steps,
          target: u("3"),
          expectedPending,
          beforeWrite: async () => {
            gate = true;
          },
        }),
      ),
    ).toBe("release_target_pending_changed");
    expect(writes).toEqual([]);
    expect(gate).toBe(false);
  }
  expect(await ledger(db)).toEqual(ledgerBefore);
  expect(await marker(db)).toEqual(markerBefore);
});

test("unknown, applied or missing targets refuse before any write; no target keeps the full run", async () => {
  const db = await fresh();
  await applyOnly(db, [u("1"), u("2")]);
  for (const [opts, code] of [
    [{ target: "upstream:20990101000009_t9.sql" }, "release_target_unknown"],
    [{ target: "verify:probe" }, "release_target_unknown"],
    [{ target: u("2") }, "release_target_not_pending"],
    [{ target: u("1"), expectedPending: [] }, "release_target_not_pending"],
    [{ expectedPending: [u("3")] }, "release_target_required"],
  ] as const) {
    const writes: string[] = [];
    expect(await failure(runMigrations(client(db, writes), { profile: LOCAL, steps, ...opts }))).toBe(code);
    expect(writes).toEqual([]);
  }
  expect(await ledger(db)).toEqual([u("1"), u("2")]);
  // Without a target the migrator is unchanged: every pending step and phase 2.
  expect(await runMigrations(client(db), { profile: LOCAL, steps })).toEqual({ applied: 2, skipped: 2, held: [] });
  expect((await marker(db))[0]!.status).toBe("pass");
});


// ---- Real tree: hold the current upstream tail on a full SELFHOSTED migrate ----------

const SELFHOSTED: MigrationProfile = { mode: "selfhosted", shim: true, bootstrap: true, verify: true, runtimeRole: "history_rt", runtimeLogin: false, functionBoundary: "global-default-revoke" };
const TARGET = "upstream:20261105047000_coordination_fact_readers.sql";
const ERASE = "upstream:20261105050000_operator_session_erase.sql";
const ERASE_FENCE = "upstream:20261105050010_operator_session_erase_fence_check.sql";
const ERASE_RUNTIME = "upstream:20261105050020_operator_session_erase_runtime.sql";
/** A consumer-gate allowlist entry only the held 050020 creates (#530). */
const RUNTIME_UPSERT = "sessions.ingest_operator_runtime_upsert(jsonb,text,text)";
const transact = (db: PGlite): Transact => (work) => db.transaction((tx) => work(tx as never)) as never;
const realDb = async () => {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  await db.exec(`CREATE ROLE history_rt NOLOGIN NOINHERIT; ALTER DEFAULT PRIVILEGES FOR ROLE postgres REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
    DO $$ BEGIN EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC',current_database()); END $$;`);
  return db;
};
const schemaNames = async () => (await plan(SELFHOSTED)).map((s) => s.name).filter((n) => n.startsWith("upstream:") || n.startsWith("96bulls:"));
const laneFile = (name: string) => {
  const lane = RELEASE_TREE.lanes.find((l) => name.startsWith(l.prefix))!;
  return `${lane.dir}/${name.slice(lane.prefix.length)}`;
};
/**
 * A snapshot of this tree in a temporary repository: commit T has this tree's schema
 * files without `held` and the 7 verifier files with a comment appended (so they differ
 * from this tree's), and its child R (the release commit) adds the held files and this
 * tree's verifier files. Returns the binding as the release plan computes it, and the
 * generation computed independently from T's working-tree files.
 */
const snapshots = new Map<string, { anchor: ReleaseTargetAnchor; independent: string }>();
async function snapshotBinding(held: string[], target = TARGET) {
  const key = `${target}|${held.join()}`;
  if (snapshots.has(key)) return snapshots.get(key)!;
  const names = await schemaNames();
  const r = newRepo();
  const kept = names.filter((n) => !held.includes(n));
  const files: Record<string, string> = {};
  for (const n of kept) files[laneFile(n)] = readFileSync(join(REPO_ROOT, laneFile(n)), "utf8");
  for (const v of RELEASE_TREE.verifiers)
    files[v.path] = `${readFileSync(join(REPO_ROOT, v.path), "utf8")}\n-- snapshot of the target commit\n`;
  const T = r.commit(files, "T");
  const independent = independentGeneration([
    ...kept.map((n) => [n, readFileSync(join(r.repo, laneFile(n)), "utf8")] as [string, string]),
    ...RELEASE_TREE.verifiers.map((v, i) => [VERIFY_NAMES[i]!, readFileSync(join(r.repo, v.path), "utf8")] as [string, string]),
  ]);
  const later: Record<string, string> = {};
  for (const n of held) later[laneFile(n)] = readFileSync(join(REPO_ROOT, laneFile(n)), "utf8");
  for (const v of RELEASE_TREE.verifiers) later[v.path] = readFileSync(join(REPO_ROOT, v.path), "utf8");
  const releaseSha = r.commit(later, "R");
  const a = releaseTargetBinding({ repo: r.repo, releaseSha, targetSha: T, target, prefix: await schemaStepDigests(held) });
  const out = { anchor: a, independent };
  snapshots.set(key, out);
  return out;
}
/**
 * The production shape: every step except TARGET and the tail after it (both lanes'
 * earlier steps) is ledgered. Setup applies them with the verifier off; its closing
 * full-manifest ACL check refuses (the 047000+ functions are missing, nothing held)
 * after every step committed, and the marker stays pending.
 */
async function prefixDatabase() {
  const db = await realDb();
  const names = await schemaNames();
  const tail = names.slice(names.indexOf(TARGET)).filter((n) => n.startsWith("upstream:"));
  const setup = (await plan(SELFHOSTED)).filter((s) => !tail.includes(s.name) && !s.name.startsWith("verify:"));
  expect(await failure(runMigrations(client(db), { profile: { ...SELFHOSTED, verify: false }, steps: setup }))).toBe("function_acl_drift");
  const have = new Set(await ledger(db));
  const split = migrationTargetSplit(names.map((name) => ({ name, pending: !have.has(name) })), TARGET);
  const { anchor: binding, independent } = await snapshotBinding(split.held);
  return { db, names, split, binding, independent, targetGeneration: binding.targetGeneration };
}
const verdict = async (db: PGlite, expected: ExpectedSchema) => {
  await db.exec("SET ROLE history_rt");
  try {
    return await schemaVerdict(expected, transact(db));
  } finally {
    await db.exec("RESET ROLE");
  }
};
const parityGeneration = async (db: PGlite) =>
  (await db.query<{ g: string | null }>(
    "SELECT target_generation AS g FROM sessions.owner_buffered_parity_expected('org_t','ws_t','user_t','epoch_t',NULL,NULL,NULL)",
  )).rows[0]!.g;
const runTarget = (db: PGlite, s: { split: { expectedPending: string[] }; binding: ReleaseTargetAnchor }, extra: object = {}) =>
  runMigrations(client(db), {
    profile: SELFHOSTED, target: TARGET, expectedPending: s.split.expectedPending,
    targetGeneration: s.binding.targetGeneration, targetBinding: bindingOf(s.binding), ...extra,
  });
const heldProcs = (db: PGlite) =>
  db.query<{ n: number }>(
    "SELECT count(*)::int n FROM pg_proc WHERE proname LIKE 'ingest_operator_erase%' OR proname LIKE 'ingest_operator_runtime%' OR proname LIKE 'ingest_erase_fence%' OR proname LIKE 'upload_consent%' OR proname IN ('buffered_session_stages_for_target', 'buffered_session_stages_for_target_paged', 'session_summary_activity_for', 'session_directory_users_for')",
  ).then((r) => r.rows[0]!.n);

test("real tree, target 047000: the target generation is target_sha's own (independently recomputed), not this tree's with or without the held steps", async () => {
  const names = await schemaNames();
  const split = migrationTargetSplit(names.map((name) => ({ name, pending: !name.startsWith("96bulls:") && names.indexOf(name) >= names.indexOf(TARGET) })), TARGET);
  expect(split.held).toContain(ERASE);
  expect(split.held).toContain(ERASE_FENCE);
  // Every upstream step after the target (as of this tree: 047010, 047020, 050000, 050010, 050020, 056000, 057000, 057010).
  expect(split.held).toEqual(names.filter((n) => n.startsWith("upstream:") && n > TARGET));
  expect(split.held).toContain("upstream:20261105047010_buffered_exact_session_stages.sql");
  expect(split.held).toContain(ERASE_RUNTIME);
  expect(split.held).toContain("upstream:20261105056000_session_summary_activity.sql");
  expect(split.held).toContain("upstream:20261105057000_session_directory_users_aggregate.sql");
  expect(split.held.every((n) => n.startsWith("upstream:") && n > TARGET)).toBe(true);
  const { anchor: a, independent } = await snapshotBinding(split.held);
  // Non-circular: the snapshot's verifier files differ from this tree's, and the expected
  // value comes from the snapshot's files, not from migrate.ts or release-target.ts.
  expect(a.targetGeneration).toBe(independent);
  expect(a.targetGeneration).not.toBe(await generation());
  const all = (await plan(SELFHOSTED)).filter((s) => s.name.startsWith("upstream:") || s.name.startsWith("96bulls:"));
  expect(a.targetGeneration).not.toBe(await generationOfSteps(all.filter((s) => !split.held.includes(s.name))));
  // The manifest's steps are this tree's prefix exactly; nothing held = generation().
  expect(a.manifest.steps).toEqual(await schemaStepDigests(split.held));
  expect(a.manifest.steps.at(-1)![0]).toBe(names.filter((n) => n.startsWith("96bulls:")).at(-1)!);
  expect(await generationOfSteps(all)).toBe(await generation());
  expect(await failure(schemaStepDigests(["upstream:20990101000000_not_in_tree.sql"]))).toBe("release_target_unknown");
});

test("real tree (1)-(3): steps held, readiness is OK for the target image, schema_pending for the full image, G2 parity binds target_sha's generation", async () => {
  const s = await prefixDatabase();
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  // The target image's readiness scope: the held suffix, bound to the approved prefix manifest.
  const prefix: ExpectedSchema = {
    ...full, names: full.names.filter((n) => !s.split.held.includes(n)), generation: s.independent,
    held: await heldScope(s.split.held, s.binding.manifest.steps),
  };
  expect(s.split.held).toContain(ERASE);
  expect(s.split.held).toContain(ERASE_FENCE);
  expect(s.split.held).toContain(ERASE_RUNTIME);
  expect(prefix.held!.find((h) => h.name === ERASE_RUNTIME)!.creates).toContain(RUNTIME_UPSERT);
  expect(s.targetGeneration).toBe(s.independent);
  expect(s.targetGeneration).not.toBe(full.generation);
  // Before the run: fenced (TARGET pending).
  expect(await verdict(s.db, prefix)).toEqual({ ok: false, reason: "schema_pending", count: 1 });
  expect(await parityGeneration(s.db)).toBeNull();
  const result = await runTarget(s.db, s);
  expect(result.held).toEqual(s.split.held);
  expect(result.applied).toBe(1);
  // (1) PASS for exactly target_sha's generation after both verifier sets; an image built
  //     at target_sha (its own --generation, recomputed independently) is ready.
  expect(await marker(s.db)).toEqual([{ generation: s.independent, status: "pass" }]);
  expect(await verdict(s.db, prefix)).toEqual({ ok: true });
  // Without the held scope the live function gate is strict: the consumer allowlist names
  // 050020's (held, absent) writer, and its ::regprocedure cast raises 42883.
  const { held: _held, ...unscoped } = prefix;
  expect(await verdict(s.db, unscoped)).toEqual({ ok: false, reason: "role_validation_failed", error_code: "42883" });
  // (2) the full-tree image stays fenced: its held steps are not in the ledger.
  expect(await verdict(s.db, full)).toEqual({ ok: false, reason: "schema_pending", count: s.split.held.length });
  // ... and never matches the target PASS even if its names were present.
  expect(await verdict(s.db, { ...prefix, generation: full.generation })).toEqual({ ok: false, reason: "validation_pending" });
  // (3) 043700 G2: owner_buffered_parity_expected reads the PASS generation, target_sha's.
  expect(await parityGeneration(s.db)).toBe(s.independent);
  // Held steps: no ledger row, no catalog object.
  for (const n of s.split.held) expect(await ledger(s.db)).not.toContain(n);
  expect(await exists(s.db, "sessions.session_erasure_fences")).toBe(false);
  expect(await heldProcs(s.db)).toBe(0);
});

test("real tree (4): the next release applies the held steps and PASS moves to the full generation", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  const prefix: ExpectedSchema = { ...full, names: full.names.filter((n) => !s.split.held.includes(n)), generation: s.targetGeneration };
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  expect(tailSplit).toEqual({ expectedPending: s.split.held, held: [] });
  // target_sha's generation is not the full one: a stale value refuses before any write.
  expect(await failure(runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: s.targetGeneration }))).toBe("release_target_generation_changed");
  expect(await marker(s.db)).toEqual([{ generation: s.targetGeneration, status: "pass" }]);
  const result = await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(result).toMatchObject({ applied: s.split.held.length, held: [] });
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  expect(await verdict(s.db, full)).toEqual({ ok: true });
  expect(await parityGeneration(s.db)).toBe(full.generation);
  // The target image is no longer ready once the full tree passed (a generation change).
  expect(await verdict(s.db, prefix)).toEqual({ ok: false, reason: "validation_pending" });
});

test("real tree (5): a failing phase 2 leaves the marker pending for target_sha's generation and everything fenced", async () => {
  const s = await prefixDatabase();
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  const prefix: ExpectedSchema = { ...full, names: full.names.filter((n) => !s.split.held.includes(n)), generation: s.targetGeneration };
  const boom = Object.assign(new Error("verifier down"), { code: "verify_failed_test" });
  expect(await failure(runTarget(s.db, s, { beforeVerify: async () => { throw boom; } }))).toBe("verify_failed_test");
  // TARGET committed (its own transaction); held steps absent; never PASS.
  expect(await ledger(s.db)).toContain(TARGET);
  expect(await ledger(s.db)).not.toContain(ERASE);
  expect(await marker(s.db)).toEqual([{ generation: s.targetGeneration, status: "pending" }]);
  expect(await verdict(s.db, prefix)).toEqual({ ok: false, reason: "validation_pending" });
  expect(await verdict(s.db, full)).toEqual({ ok: false, reason: "schema_pending", count: s.split.held.length });
  expect(await parityGeneration(s.db)).toBeNull();
});

test("real tree: a prefix the phase 2 verifiers cannot validate (later-lane steps held) fails closed, marker pending", async () => {
  const db = await realDb();
  const names = await schemaNames();
  const split = migrationTargetSplit(names.map((name) => ({ name, pending: true })), TARGET);
  // From empty, an upstream target also holds the whole 96bulls lane, whose objects
  // the verifiers require; the snapshot commit has no 96bulls lane at all.
  expect(split.held.some((n) => n.startsWith("96bulls:"))).toBe(true);
  const { anchor: a } = await snapshotBinding(split.held);
  expect(await failure(runMigrations(client(db), {
    profile: SELFHOSTED, target: TARGET, expectedPending: split.expectedPending,
    targetGeneration: a.targetGeneration, targetBinding: bindingOf(a),
  }))).not.toBeNull();
  expect(await marker(db)).toEqual([{ generation: a.targetGeneration, status: "pending" }]);
  expect(await parityGeneration(db)).toBeNull();
});

test("real tree: the prefix-scoped ACL check excuses only absent functions a held step creates", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const heldSql = await Promise.all(
    (await plan(SELFHOSTED)).filter((st) => s.split.held.includes(st.name)).map((st) => Bun.file(st.path).text()),
  );
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt", heldSql)).toEqual([]);
  // Unscoped, the full manifest names every held function as missing.
  const unscoped = await sessionsFunctionAclDrift(c, "history_rt");
  expect(unscoped.length).toBeGreaterThan(0);
  // 174329 creates these exact publication-origin signatures after the target.
  // Keep this inventory closed: a future function or different arity is not excused.
  const heldPublicationOriginFunctions = [
    "sessions.ingest_publication_claim_origin(jsonb,text,text)",
    "sessions.ingest_publication_gc_claim_origin(jsonb,text,text)",
    "sessions.ingest_publication_gc_finish_origin(jsonb,text,text)",
    "sessions.ingest_publication_origin_attempt(jsonb,text,text,boolean)",
    "sessions.ingest_publication_origin_check(uuid,text,text)",
    "sessions.ingest_publication_origin_derived(jsonb,text,text,boolean)",
    "sessions.ingest_publication_origin_immutable()",
    "sessions.ingest_publication_origin_validate(text,text)",
    "sessions.ingest_publication_prepare_origin(jsonb,text,text)",
    "sessions.ingest_publication_register_objects_origin(jsonb,text,text)",
    "sessions.ingest_publication_register_objects_unbound_062590(jsonb)",
    "sessions.session_publication_register_object_origin(jsonb,text,text)",
    "sessions.session_publication_register_object_unbound_062590(jsonb)",
  ];
  const isMissingPublicationOrigin = (diagnostic: string) =>
    heldPublicationOriginFunctions.some((fn) => diagnostic.startsWith(`${fn}: missing (expected `));
  // 20261206200000 (ingest bookkeeping cleanup) creates these exact signatures in its held step. Closed inventory,
  // like the publication-origin one: a different name suffix or arity is not excused.
  const heldCleanupFunctions = [
    "sessions.ingest_bookkeeping_cleanup_barrier()",
    "sessions.ingest_bookkeeping_cleanup_custody(jsonb)",
    "sessions.ingest_bookkeeping_cleanup_seats(jsonb)",
  ];
  const isMissingCleanup = (diagnostic: string) =>
    heldCleanupFunctions.some((fn) => diagnostic.startsWith(`${fn}: missing (expected `));
  // 20261206210000-20261208011000 (work groups through hosted evidence catch-up) create these exact signatures in held
  // steps. Closed inventory, like the two above: a different name suffix or arity is not excused.
  const heldWorkGroupsFunctions = [
    "sessions.work_groups_erase_directory_v1()",
    "sessions.work_groups_page_v1(text,text,text,text,text,integer)",
    "sessions.work_groups_publish_v1(text,text,jsonb)",
    "sessions.work_groups_spawn_rows_v1(text,text,integer)",
    "sessions.work_groups_task_rows_v1(text,text,integer)",
    "sessions.work_groups_workspaces_v1(text[],text,text,integer)",
    "sessions.session_directory_work_group_evidence_guard()",
    "sessions.work_group_evidence_catch_up_v1(integer)",
    "sessions.work_group_evidence_catch_up_run_v1(integer)",
  ];
  const isMissingWorkGroups = (diagnostic: string) =>
    heldWorkGroupsFunctions.some((fn) => diagnostic.startsWith(`${fn}: missing (expected `));
  // 20261208030000 (operator erase unverified receipts) and 96bulls 0007 (summary erase cutover) create these exact
  // signatures in held steps. Closed inventory, like the ones above.
  const heldOperatorEraseWorkerFunctions = [
    "sessions.operator_erase_install_mode_guard()",
    "sessions.ingest_operator_sweep_row_guard()",
    "sessions.operator_erase_eligible_v1(text,text,text,text)",
    "sessions.operator_erase_worker_history_v1()",
    "sessions.operator_erase_mode_text()",
    "sessions.operator_erase_install_mode_v1()",
    "sessions.operator_erase_receipt_class()",
    "sessions.operator_erase_admission_v1(boolean)",
    "sessions.operator_erase_record_unverified_core(text,text,text,text,boolean,boolean)",
    "sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean)",
    "sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean)",
    "sessions.ingest_operator_sweep_end(text,text,text,text,text)",
    "sessions.ingest_operator_sweep_claim(uuid,text,text)",
    "sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text)",
    "sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)",
    "sessions.operator_erase_select_worker_transition_v1(boolean,text,text)",
    "sessions.summary_erase_statement_gate()",
    "sessions.summary_write_fenced_v1(text,text,text,text[])",
    "sessions.summary_publish_v1(jsonb)",
    "sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)",
  ];
  const isMissingOperatorEraseWorker = (diagnostic: string) =>
    heldOperatorEraseWorkerFunctions.some((fn) => diagnostic.startsWith(`${fn}: missing (expected `));
  expect(unscoped.every((d) => /^sessions\.(buffered_session_stages_for_target|ingest_operator_erase_|operator_user_erase_|ingest_operator_runtime_|ingest_erase_fence_|session_summary_activity_for|session_directory_users_for|upload_consent_|coordination_advisories_|coordination_advisor_|ingest_origin_|ingest_turn_|ingest_set_session_uploads_internal|buffered_turn_sources_for|aa_session_directory_hide_turn_only|ingest_legacy_export_scope_authority_register|legacy_export_privacy_|summary_regeneration_audit_|read_api_token_issue_v2|relayfacts_|relayfacts_evidence_|search_reconcile_|session_analysis_cutover_free|session_analysis_first_seen_v1|org_s3_cutover_|staged_facts_|session_intel_controls_v1|session_intel_workspace_|session_analysis_schedule_|session_analysis_admit_live_v1|session_analysis_admit_job_v1|list_session_directory_readiness_for|query_session_directory_readiness_for|lazy_ack_t2_|enqueue_managed_search_wake_v1|managed_search_wake_v1|guard_managed_search_|archive_search_stage_v1|search_stage_archive_seal_v1|claim_search_jobs_v1|settle_search_job_v1|search_job_claim_attempts_v1|search_letter_id_v1|resume_search_contention_v1|claim_search_probe_v1|search_job_lease_v1|ingest_org_admission_hold_|ingest_org_erasure_history_|ingest_publication_prepare_azure|ingest_publication_prepare_images|ingest_publication_namespace_move|session_index_namespace_changed|upsert_session_index_azure)\w*\(.*\): missing/.test(d) || isMissingPublicationOrigin(d) || isMissingCleanup(d) || isMissingWorkGroups(d) || isMissingOperatorEraseWorker(d))).toBe(true);
  expect(unscoped.filter(isMissingPublicationOrigin).map((d) => d.slice(0, d.indexOf(": missing"))).sort())
    .toEqual([...heldPublicationOriginFunctions].sort());
  expect(unscoped.filter(isMissingCleanup).map((d) => d.slice(0, d.indexOf(": missing"))).sort())
    .toEqual([...heldCleanupFunctions].sort());
  expect(unscoped.filter(isMissingWorkGroups).map((d) => d.slice(0, d.indexOf(": missing"))).sort())
    .toEqual([...heldWorkGroupsFunctions].sort());
  expect(unscoped.some((d) => d.startsWith("sessions.ingest_operator_runtime_upsert(jsonb,text,text): missing"))).toBe(true);
  expect(unscoped.some((d) => d.startsWith("sessions.buffered_session_stages_for_target("))).toBe(true);
  // A function a held step only replaces (it exists) is still compared exactly.
  await s.db.exec("GRANT EXECUTE ON FUNCTION sessions.ingest_commit_batch(jsonb) TO PUBLIC");
  expect((await sessionsFunctionAclDrift(c, "history_rt", heldSql)).join(";")).toContain("sessions.ingest_commit_batch(jsonb)");
  await s.db.exec("REVOKE EXECUTE ON FUNCTION sessions.ingest_commit_batch(jsonb) FROM PUBLIC");
  expect(await sessionsFunctionAclDrift(c, "history_rt", heldSql)).toEqual([]);
  // A held step's function that already exists (created early) is compared exactly too.
  await s.db.exec("CREATE FUNCTION sessions.ingest_erase_fence_index_lock() RETURNS void LANGUAGE sql AS 'SELECT'; GRANT EXECUTE ON FUNCTION sessions.ingest_erase_fence_index_lock() TO history_rt");
  expect((await sessionsFunctionAclDrift(c, "history_rt", heldSql)).join(";")).toContain("sessions.ingest_erase_fence_index_lock()");
});

/** The refusal's code and message (failure() keeps only the code). */
const refusal = (p: Promise<unknown>) =>
  p.then(() => null, (e: { code?: string; message?: string }) => ({ code: e.code ?? "no_code", message: String(e.message) }));
const heldSqlOf = async (held: readonly string[]) =>
  Promise.all((await plan(SELFHOSTED)).filter((st) => held.includes(st.name)).map((st) => Bun.file(st.path).text()));

test("real tree: an absent listed runtime function that no held step creates refuses function_acl_drift on a release-target run, never PASS", async () => {
  const s = await prefixDatabase();
  const fn = "sessions.clean_root_commit(text)";
  expect(RUNTIME_APPLICATION_FUNCTIONS).toContain(fn);
  expect((await s.db.query<{ sig: string }>(`SELECT oid::regprocedure::text AS sig FROM pg_proc WHERE oid = to_regprocedure('${fn}')`)).rows).toHaveLength(1);
  // Not excused by the held scope: no held step creates it.
  expect(createdSessionsFunctions(await heldSqlOf(s.split.held)).has(fn)).toBe(false);
  await s.db.exec(`DROP FUNCTION ${fn}`);
  const err = await refusal(runTarget(s.db, s));
  expect(err?.code).toBe("function_acl_drift");
  expect(err?.message).toContain("runtime application functions missing from the schema");
  expect(err?.message).toContain(fn);
  expect((await marker(s.db)).some((m) => m.status === "pass")).toBe(false);
});

test("real tree: after the full tree including 062000, a dropped coordination advisories worker function refuses function_acl_drift on the next run", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const CA = "upstream:20261105062000_coordination_advisories.sql";
  expect(s.split.held).toContain(CA);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(CA);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  const fn = "sessions.coordination_advisories_sweep_v1()";
  expect(RUNTIME_APPLICATION_FUNCTIONS).toContain(fn);
  await s.db.exec(`DROP FUNCTION ${fn}`);
  // Nothing is held now, so nothing excuses the absent function.
  const err = await refusal(runMigrations(client(s.db), { profile: SELFHOSTED }));
  expect(err?.code).toBe("function_acl_drift");
  expect(err?.message).toContain("runtime application functions missing from the schema");
  expect(err?.message).toContain(fn);
  expect((await marker(s.db)).some((m) => m.status === "pass")).toBe(false);
});

test("real tree: after the full tree including 062070, a dropped coordination advisor reader refuses function_acl_drift on the next run", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const AR = "upstream:20261105062070_coordination_advisor_readers.sql";
  expect(s.split.held).toContain(AR);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(AR);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  const fn = "sessions.coordination_advisories_recent_v1(text,text,timestamp with time zone)";
  expect(RUNTIME_APPLICATION_FUNCTIONS).toContain(fn);
  await s.db.exec("DROP FUNCTION sessions.coordination_advisories_recent_v1(text,text,timestamptz)");
  const err = await refusal(runMigrations(client(s.db), { profile: SELFHOSTED }));
  expect(err?.code).toBe("function_acl_drift");
  expect(err?.message).toContain(fn);
  expect((await marker(s.db)).some((m) => m.status === "pass")).toBe(false);
});

test("real tree: after the full tree including 062080, a dropped relayfacts worker function refuses function_acl_drift on the next run", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const MD = "upstream:20261105062080_memory_documents.sql";
  expect(s.split.held).toContain(MD);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(MD);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  const fn = "sessions.relayfacts_insert_v1(text,text,jsonb)";
  expect(RUNTIME_APPLICATION_FUNCTIONS).toContain(fn);
  // The read-API functions are not runtime application functions.
  expect(RUNTIME_APPLICATION_FUNCTIONS.filter((f) => f.startsWith("sessions.relayfacts_")).sort()).toEqual([
    // 062150's claims writer, supersede and reader are the same worker's.
    "sessions.relayfacts_claims_insert_v1(text,text,jsonb)", "sessions.relayfacts_claims_supersede_v1(text,text,uuid,uuid)",
    "sessions.relayfacts_claims_v1(text,text,text,text,timestamp with time zone,integer)",
    "sessions.relayfacts_insert_v1(text,text,jsonb)", "sessions.relayfacts_supersede_v1(text,text,uuid,uuid)",
  ]);
  await s.db.exec(`DROP FUNCTION ${fn}`);
  // Nothing is held now, so nothing excuses the absent function.
  const err = await refusal(runMigrations(client(s.db), { profile: SELFHOSTED }));
  expect(err?.code).toBe("function_acl_drift");
  expect(err?.message).toContain("runtime application functions missing from the schema");
  expect(err?.message).toContain(fn);
  expect((await marker(s.db)).some((m) => m.status === "pass")).toBe(false);
});

test("real tree: after the full tree including 062090, the relayfacts erase function is ingest-only and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const MDE = "upstream:20261105062090_relayfacts_erase.sql";
  expect(s.split.held).toContain(MDE);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(MDE);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  const fn = "sessions.relayfacts_evidence_erase_session_v1(text,text,text,text,uuid)";
  // The erase runs as the ingest login inside the operator erase lease, never as the runtime role.
  expect(RUNTIME_APPLICATION_FUNCTIONS.filter((f) => f.startsWith("sessions.relayfacts_evidence_"))).toEqual([]);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO service_role`);
  expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
});

test("real tree: after the full tree including 062100, the relayfacts per-user erase is owner-only and any grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const MUE = "upstream:20261105062100_relayfacts_user_erase.sql";
  expect(s.split.held).toContain(MUE);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(MUE);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  // The per-user erase job connects as the schema owner; no runtime role, not even the ingest login, may call it.
  expect(RUNTIME_APPLICATION_FUNCTIONS.filter((f) => f.startsWith("sessions.relayfacts_user_erase_"))).toEqual([]);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  for (const [fn, role] of [
    ["sessions.relayfacts_user_erase_v1(text,text,text,text)", "bulls96_session_ingest"],
    ["sessions.relayfacts_user_erase_guard_v1()", "service_role"],
  ] as const) {
    await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO ${role}`);
    expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
    await s.db.exec(`REVOKE EXECUTE ON FUNCTION ${fn} FROM ${role}`);
    expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  }
});

test("real tree: after the full tree including 062110, the staged reconcile writers are EXECUTE for search_consumer_runtime only and any other grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const SRS = "upstream:20261105062110_search_reconcile_staging.sql";
  expect(s.split.held).toContain(SRS);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(SRS);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  // Consumer-only: never in the general runtime list; the seven writers are the consumer's, the two helpers nobody's.
  expect(RUNTIME_APPLICATION_FUNCTIONS.filter((f) => f.startsWith("sessions.search_reconcile_"))).toEqual([]);
  const writers = CONSUMER_RUNTIME_FUNCTIONS.filter((f) => f.startsWith("sessions.search_reconcile_"));
  expect(writers.length).toBe(7);
  const grantees = async (fn: string) =>
    (await s.db.query<{ g: string }>(
      "SELECT DISTINCT CASE a.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END g FROM pg_proc p, aclexplode(p.proacl) a WHERE p.oid = $1::regprocedure AND a.privilege_type = 'EXECUTE' AND a.grantee <> p.proowner ORDER BY 1",
      [fn])).rows.map((r) => r.g);
  for (const fn of writers) expect(await grantees(fn), fn).toEqual(["search_consumer_runtime"]);
  for (const fn of ["sessions.search_reconcile_caller_v1()", "sessions.search_reconcile_lease_v1(bigint,uuid)"]) expect(await grantees(fn), fn).toEqual([]);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  for (const [fn, role] of [
    ["sessions.search_reconcile_claim_v1(text,text,text,text,text,bigint,text,integer)", "bulls96_read_api"],
    ["sessions.search_reconcile_lease_v1(bigint,uuid)", "search_consumer_runtime"],
  ] as const) {
    await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO ${role}`);
    expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
    await s.db.exec(`REVOKE EXECUTE ON FUNCTION ${fn} FROM ${role}`);
    expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  }
});

test("real tree: after the full tree including 062140, the staged output facts writers are EXECUTE for search_consumer_runtime only and any other grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const SOF = "upstream:20261105062140_staged_output_facts.sql";
  expect(s.split.held).toContain(SOF);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(SOF);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  // Consumer-only: never in the general runtime list; the five writers are the consumer's, the three helpers nobody's.
  expect(RUNTIME_APPLICATION_FUNCTIONS.filter((f) => f.startsWith("sessions.staged_facts_"))).toEqual([]);
  const writers = CONSUMER_RUNTIME_FUNCTIONS.filter((f) => f.startsWith("sessions.staged_facts_"));
  expect(writers.length).toBe(5);
  const grantees = async (fn: string) =>
    (await s.db.query<{ g: string }>(
      "SELECT DISTINCT CASE a.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END g FROM pg_proc p, aclexplode(p.proacl) a WHERE p.oid = $1::regprocedure AND a.privilege_type = 'EXECUTE' AND a.grantee <> p.proowner ORDER BY 1",
      [fn])).rows.map((r) => r.g);
  for (const fn of writers) expect(await grantees(fn), fn).toEqual(["search_consumer_runtime"]);
  for (const fn of ["sessions.staged_facts_run_v1(bigint,uuid,text[])", "sessions.staged_facts_whole_v1(bigint)", "sessions.staged_facts_reset_v1()"]) expect(await grantees(fn), fn).toEqual([]);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  for (const [fn, role] of [
    ["sessions.staged_facts_reconcile_v1(bigint,uuid,text,text,text,text[],text,boolean,bigint)", "bulls96_read_api"],
    ["sessions.staged_facts_whole_v1(bigint)", "search_consumer_runtime"],
  ] as const) {
    await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO ${role}`);
    expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
    await s.db.exec(`REVOKE EXECUTE ON FUNCTION ${fn} FROM ${role}`);
    expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  }
});

test("real tree: after the full tree including 062180, the claims scheduler's admission, candidates and scheduled-job gate are service_role and runtime functions, the helpers owner-only, and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const CSC = "upstream:20261105062180_claims_scheduler.sql";
  expect(s.split.held).toContain(CSC);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(CSC);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  const schedule = "sessions.session_analysis_schedule_v1(text,text,text,integer,integer,integer,bigint,bigint)";
  const candidates = "sessions.session_analysis_schedule_candidates_v1(integer,integer,integer)";
  const job = "sessions.session_analysis_schedule_job_v1(uuid)";
  const live = "sessions.session_analysis_admit_live_v1(text,text,text)";
  expect(RUNTIME_APPLICATION_FUNCTIONS).toEqual(expect.arrayContaining([schedule, candidates, job]));
  expect(RUNTIME_APPLICATION_FUNCTIONS).not.toContain(live);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  await s.db.exec(`DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bulls96_read_api') THEN CREATE ROLE bulls96_read_api; END IF; END $$`);
  for (const [fn, role] of [[schedule, "bulls96_read_api"], [candidates, "bulls96_read_api"], [job, "bulls96_read_api"], [live, "service_role"]] as const) {
    await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO ${role}`);
    expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
    await s.db.exec(`REVOKE EXECUTE ON FUNCTION ${fn} FROM ${role}`);
    expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  }
});

test("real tree: after the full tree including 062150, the relayfacts claims writer, supersede and reader are service_role and runtime functions, never read-API ones, and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const RFC = "upstream:20261105062150_relayfacts_claims.sql";
  expect(s.split.held).toContain(RFC);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(RFC);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  const writer = "sessions.relayfacts_claims_insert_v1(text,text,jsonb)";
  const supersede = "sessions.relayfacts_claims_supersede_v1(text,text,uuid,uuid)";
  const reader = "sessions.relayfacts_claims_v1(text,text,text,text,timestamp with time zone,integer)";
  const trigger = "sessions.relayfacts_claims_fence_guard_v1()";
  // The analysis worker's runtime role holds the writer, supersede and the reader; the fence guard is owner-only.
  expect(RUNTIME_APPLICATION_FUNCTIONS).toEqual(expect.arrayContaining([writer, supersede, reader]));
  expect(RUNTIME_APPLICATION_FUNCTIONS).not.toContain(trigger);
  expect(CONSUMER_RUNTIME_FUNCTIONS.filter((f) => f.startsWith("sessions.relayfacts_"))).toEqual([]);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  await s.db.exec(`DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bulls96_read_api') THEN CREATE ROLE bulls96_read_api; END IF; END $$`);
  for (const [fn, role] of [[reader, "bulls96_read_api"], [writer, "bulls96_read_api"], [supersede, "bulls96_session_ingest"], [trigger, "service_role"]] as const) {
    await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO ${role}`);
    expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
    await s.db.exec(`REVOKE EXECUTE ON FUNCTION ${fn} FROM ${role}`);
    expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  }
});

test("real tree: after the full tree including 062120, the cutover proof is a runtime function, never a read-API one, and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const OSC = "upstream:20261105062120_analysis_org_s3_cutover.sql";
  expect(s.split.held).toContain(OSC);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(OSC);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  const fn = "sessions.session_analysis_cutover_free(text,text,text,text,timestamp with time zone)";
  // The analysis worker's runtime role holds it; the immutability trigger function is owner-only.
  expect(RUNTIME_APPLICATION_FUNCTIONS).toContain(fn);
  expect(RUNTIME_APPLICATION_FUNCTIONS.filter((f) => f.startsWith("sessions.org_s3_cutover_"))).toEqual([]);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  await s.db.exec(`DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bulls96_read_api') THEN CREATE ROLE bulls96_read_api; END IF; END $$`);
  await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO bulls96_read_api`);
  expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
});

test("real tree: controls getter is runtime-only and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const controls = "upstream:20261105062160_session_intel_controls.sql";
  expect(s.split.held).toContain(controls);
  const last = s.split.held.at(-1)!;
  const tail = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tail.expectedPending, targetGeneration: full.generation });
  const fn = "sessions.session_intel_controls_v1(text,text)";
  expect(await ledger(s.db)).toContain(controls);
  expect(RUNTIME_APPLICATION_FUNCTIONS).toContain(fn);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  expect((await s.db.query<{ allowed: boolean }>("SELECT has_table_privilege('history_rt','sessions.session_intel_controls','SELECT') AS allowed")).rows[0]?.allowed).toBe(false);
  await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO bulls96_read_api`);
  expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
});

test("real tree: the 062170 workspace-view readers are read-API functions only, never runtime ones, and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const step = "upstream:20261105062170_session_intel_workspace.sql";
  expect(s.split.held).toContain(step);
  const last = s.split.held.at(-1)!;
  const tail = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tail.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(step);
  const fns = ["sessions.session_intel_workspace_alerts_v1(text,text,integer)", "sessions.session_intel_workspace_claims_v1(text,text,text[],integer)"];
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  for (const fn of fns) {
    expect(RUNTIME_APPLICATION_FUNCTIONS).not.toContain(fn);
    for (const role of ["history_rt", "service_role"])
      expect([fn, role, (await s.db.query<{ ok: boolean }>("SELECT has_function_privilege($1, $2, 'EXECUTE') ok", [role, fn])).rows[0]!.ok]).toEqual([fn, role, false]);
    expect((await s.db.query<{ ok: boolean }>("SELECT has_function_privilege('bulls96_read_api', $1, 'EXECUTE') ok", [fn])).rows[0]!.ok).toBe(true);
  }
  await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fns[0]} TO history_rt`);
  expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fns[0]}: `))).toBe(true);
});

test("real tree: the 062190 priority-first advisories reader is a read-API function only, never a runtime one, and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const step = "upstream:20261105062190_coordination_advisories_pending_priority.sql";
  expect(s.split.held).toContain(step);
  const last = s.split.held.at(-1)!;
  const tail = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tail.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(step);
  const fn = "sessions.coordination_advisories_pending_for_v2(text,text,text,text,integer)";
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  expect(RUNTIME_APPLICATION_FUNCTIONS).not.toContain(fn);
  for (const role of ["history_rt", "service_role"])
    expect([role, (await s.db.query<{ ok: boolean }>("SELECT has_function_privilege($1, $2, 'EXECUTE') ok", [role, fn])).rows[0]!.ok]).toEqual([role, false]);
  expect((await s.db.query<{ ok: boolean }>("SELECT has_function_privilege('bulls96_read_api', $1, 'EXECUTE') ok", [fn])).rows[0]!.ok).toBe(true);
  await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO service_role`);
  expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
});

test("real tree: after the full tree including 062210, the T2 flip and gate functions are owner-only, the gate is off, the mode is 'main', the replaced ACK keeps its ACL, and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const T2 = "upstream:20261105062210_lazy_ack_t2.sql";
  expect(s.split.held).toContain(T2);
  const last = s.split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(T2);
  expect(await marker(s.db)).toEqual([{ generation: full.generation, status: "pass" }]);
  const flip = "sessions.lazy_ack_t2_set_mode(text)", gateFn = "sessions.lazy_ack_t2_set_gate(text)";
  for (const fn of [flip, gateFn]) { expect(RUNTIME_APPLICATION_FUNCTIONS).not.toContain(fn); expect(CONSUMER_RUNTIME_FUNCTIONS).not.toContain(fn); }
  expect((await s.db.query<{ c: string[] }>("SELECT proconfig c FROM pg_proc WHERE oid='sessions.ingest_lazy_ack_batch(jsonb)'::regprocedure")).rows[0]!.c)
    .toEqual(["search_path=pg_catalog, pg_temp"]);
  expect((await s.db.query<{ gate: string; mode: string }>("SELECT gate,mode FROM sessions.lazy_ack_t2_mode")).rows).toEqual([{ gate: "off", mode: "main" }]);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  for (const fn of [flip, gateFn]) for (const role of ["bulls96_session_ingest", "service_role"]) {
    await s.db.exec(`GRANT EXECUTE ON FUNCTION ${fn} TO ${role}`);
    expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${fn}: `))).toBe(true);
    await s.db.exec(`REVOKE EXECUTE ON FUNCTION ${fn} FROM ${role}`);
    expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  }
});

test("real tree: the 062200 readiness list functions are read-API functions only, never runtime ones, and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const step = "upstream:20261105062200_session_directory_list_readiness.sql";
  expect(s.split.held).toContain(step);
  const last = s.split.held.at(-1)!;
  const tail = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tail.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(step);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  for (const fn of ["sessions.list_session_directory_readiness_for(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer,boolean)", "sessions.query_session_directory_readiness_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text,text,integer,boolean)"]) {
    expect(RUNTIME_APPLICATION_FUNCTIONS).not.toContain(fn);
    for (const role of ["history_rt", "service_role"])
      expect([role, (await s.db.query<{ ok: boolean }>("SELECT has_function_privilege($1, $2, 'EXECUTE') ok", [role, fn])).rows[0]!.ok]).toEqual([role, false]);
    expect((await s.db.query<{ ok: boolean }>("SELECT has_function_privilege('bulls96_read_api', $1, 'EXECUTE') ok", [fn])).rows[0]!.ok).toBe(true);
  }
  await s.db.exec(`GRANT EXECUTE ON FUNCTION sessions.query_session_directory_readiness_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text,text,integer,boolean) TO service_role`);
  expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith("sessions.query_session_directory_readiness_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text,text,integer,boolean): "))).toBe(true);
});

test("real tree: the 062220 advisory instance keeps v1's grants: upsert_v2 is a worker (and runtime) function, ack_v2 and pending_for_v3 read-API only, the fenced v1 ACLs unchanged, and an extra grant is ACL drift", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const step = "upstream:20261105062220_coordination_advisories_incarnation.sql";
  expect(s.split.held).toContain(step);
  const last = s.split.held.at(-1)!;
  const tail = migrationTargetSplit(s.names.map((name) => ({ name, pending: s.split.held.includes(name) })), last);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  await runMigrations(client(s.db), { profile: SELFHOSTED, target: last, expectedPending: tail.expectedPending, targetGeneration: full.generation });
  expect(await ledger(s.db)).toContain(step);
  const c = client(s.db);
  expect(await sessionsFunctionAclDrift(c, "history_rt")).toEqual([]);
  const upsert = "sessions.coordination_advisories_upsert_v2(text,text,jsonb)";
  const readers = ["sessions.coordination_advisories_ack_v2(text,text,text,text,text,uuid)", "sessions.coordination_advisories_pending_for_v3(text,text,text,text,integer)"];
  const can = async (role: string, fn: string) => (await s.db.query<{ ok: boolean }>("SELECT has_function_privilege($1, $2, 'EXECUTE') ok", [role, fn])).rows[0]!.ok;
  expect(RUNTIME_APPLICATION_FUNCTIONS).toContain(upsert);
  for (const role of ["history_rt", "service_role"]) expect([role, await can(role, upsert)]).toEqual([role, true]);
  expect(await can("bulls96_read_api", upsert)).toBe(false);
  for (const fn of readers) {
    expect(RUNTIME_APPLICATION_FUNCTIONS).not.toContain(fn);
    for (const role of ["history_rt", "service_role"]) expect([role, fn, await can(role, fn)]).toEqual([role, fn, false]);
    expect(await can("bulls96_read_api", fn)).toBe(true);
  }
  // The three fenced v1 mutators keep 062000's ACL (CREATE OR REPLACE keeps it).
  for (const [fn, role] of [["sessions.coordination_advisories_upsert_v1(text,text,jsonb)", "service_role"],
    ["sessions.coordination_advisories_mark_delivered_v1(text,text,text,text,text)", "service_role"],
    ["sessions.coordination_advisories_ack_v1(text,text,text,text,text)", "bulls96_read_api"]] as const)
    expect([fn, await can(role, fn)]).toEqual([fn, true]);
  await s.db.exec(`GRANT EXECUTE ON FUNCTION ${readers[0]} TO service_role`);
  expect((await sessionsFunctionAclDrift(c, "history_rt")).some((d) => d.startsWith(`${readers[0]}: `))).toBe(true);
});

test("real tree: the live gate excuses only absent signatures a held, unledgered step creates", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  const held = await heldScope(s.split.held, s.binding.manifest.steps);
  const prefix: ExpectedSchema = { ...full, names: full.names.filter((n) => !s.split.held.includes(n)), generation: s.independent, held };
  expect(await verdict(s.db, prefix)).toEqual({ ok: true });
  const absentOk = new Set(held.flatMap((h) => h.creates));
  const gate = async (consumer: readonly string[]) => {
    await s.db.exec("SET ROLE history_rt");
    try {
      return await failure(s.db.exec(sessionsFunctionGateSql(absentOk, { runtime: RUNTIME_APPLICATION_FUNCTIONS, consumer })));
    } finally {
      await s.db.exec("RESET ROLE");
    }
  };
  expect(await gate(CONSUMER_RUNTIME_FUNCTIONS)).toBeNull();
  // A typo in an allowlist entry is never excused.
  expect(await gate([...CONSUMER_RUNTIME_FUNCTIONS, "sessions.ingest_operator_runtime_upsrt(jsonb,text,text)"])).toBe("42883");
  // Nor a wrong overload of a held step's function (right name, other argument types).
  expect(await gate([...CONSUMER_RUNTIME_FUNCTIONS, "sessions.ingest_operator_runtime_upsert(jsonb,text)"])).toBe("42883");
  // A held entry the ledger has excuses nothing: scoped to a ledgered step only, the
  // gate stays strict for the real (unledgered, unscoped) held steps.
  const ledgered = prefix.names.filter((n) => n.startsWith("upstream:")).at(-1)!;
  const stale: ExpectedSchema = { ...prefix, names: prefix.names.filter((n) => n !== ledgered), held: await heldScope([ledgered]) };
  expect(await verdict(s.db, stale)).toEqual({ ok: false, reason: "role_validation_failed", error_code: "42883" });
  // A held name that is also one of the image's steps is a mismatch, refused.
  expect(await verdict(s.db, { ...prefix, held: await heldScope([...s.split.held, ledgered]) }))
    .toEqual({ ok: false, reason: "role_validation_failed", error_code: "release_target_held_mismatch" });
  // ... as is a held name that the image's step digests do not know.
  const { [s.split.held[0]!]: _dropped, ...shas } = prefix.shas!;
  expect(await verdict(s.db, { ...prefix, shas }))
    .toEqual({ ok: false, reason: "role_validation_failed", error_code: "release_target_held_mismatch" });
  // Held list vs the bound manifest: one step fewer, or a manifest that is not the prefix, refuses.
  expect(await failure(heldScope(s.split.held.slice(1), s.binding.manifest.steps))).toBe("release_target_manifest_changed");
  expect(await failure(heldScope(s.split.held, s.binding.manifest.steps.slice(0, -1)))).toBe("release_target_manifest_changed");
  expect(await failure(heldScope(s.split.held, s.binding.manifest.steps.map(([n], i) => [n, i ? "0".repeat(64) : "f".repeat(64)] as [string, string]))))
    .toBe("release_target_manifest_changed");
  expect(await failure(heldScope([...s.split.held, "upstream:20990101000000_not_in_tree.sql"]))).toBe("release_target_unknown");
  // A function an applied prefix step owns is never excused, even when a held step also
  // (re)creates it: missing from the applied prefix, the gate raises 42883.
  const prefixOwned = "sessions.output_facts_state(text,text,text,text[],text)";
  expect(held.flatMap((h) => h.creates)).not.toContain(prefixOwned);
  await s.db.exec(`DROP FUNCTION ${prefixOwned}`);
  expect(await verdict(s.db, prefix)).toEqual({ ok: false, reason: "role_validation_failed", error_code: "42883" });
});

test("real tree: schemaVerdict trusts only a heldScope() map; forged, copied or mutated scopes are refused before any SQL", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  const held = await heldScope(s.split.held, s.binding.manifest.steps);
  const prefix: ExpectedSchema = { ...full, names: full.names.filter((n) => !s.split.held.includes(n)), generation: s.independent, held };
  const untrusted = { ok: false, reason: "role_validation_failed", error_code: "release_target_held_untrusted" };
  const runtime = held.find((h) => h.name === ERASE_RUNTIME)!;
  expect(runtime.creates).toContain(RUNTIME_UPSERT);
  // Deep-frozen: the array, each entry and each creates list.
  expect(Object.isFrozen(held)).toBe(true);
  expect(held.every((h) => Object.isFrozen(h) && Object.isFrozen(h.creates))).toBe(true);
  const prefixOwned = "sessions.output_facts_state(text,text,text,text[],text)";
  // Mutation of a legit scope throws (ES modules are strict) and changes nothing.
  expect(() => (runtime.creates as string[]).push(prefixOwned)).toThrow();
  expect(() => { (runtime as { creates: readonly string[] }).creates = [prefixOwned]; }).toThrow();
  expect(() => (held as { name: string; creates: string[] }[]).push({ name: ERASE_RUNTIME, creates: [prefixOwned] })).toThrow();
  expect(held.flatMap((h) => h.creates)).not.toContain(prefixOwned);
  expect(await verdict(s.db, prefix)).toEqual({ ok: true });
  // Copies with the same content are refused, before any SQL (the transaction never opens).
  const plain = held.map((h) => ({ name: h.name, creates: [...h.creates] }));
  let opened = 0;
  const counting: Transact = async () => { opened++; throw new Error("transaction must not open"); };
  for (const copy of [plain, [...held], structuredClone(held), held.slice(), JSON.parse(JSON.stringify(held)), new Proxy(held, {})]) {
    expect(await schemaVerdict({ ...prefix, held: copy }, counting)).toEqual(untrusted);
    expect(await verdict(s.db, { ...prefix, held: copy })).toEqual(untrusted);
  }
  expect(await schemaVerdict({ ...prefix, held: [] }, counting)).toEqual(untrusted);
  expect(opened).toBe(0);
  // verify-replica's probe: the prefix-owned function dropped, the legit scope is strict
  // (42883); the same map with that signature appended to the held 047010 entry's
  // creates is refused, never ok:true.
  await s.db.exec(`DROP FUNCTION ${prefixOwned}`);
  expect(await verdict(s.db, prefix)).toEqual({ ok: false, reason: "role_validation_failed", error_code: "42883" });
  const stages = "upstream:20261105047010_buffered_exact_session_stages.sql";
  expect(held.some((h) => h.name === stages)).toBe(true);
  const forged = held.map((h) => ({ name: h.name, creates: h.name === stages ? [...h.creates, prefixOwned] : [...h.creates] }));
  expect(await verdict(s.db, { ...prefix, held: forged })).toEqual(untrusted);
  // A fresh array of registered entries is not a scope either.
  expect(await verdict(s.db, { ...prefix, held: [...held.filter((h) => h !== runtime), runtime] })).toEqual(untrusted);
  // Without a held scope the gate stays strict.
  const { held: _held, ...unscoped } = prefix;
  expect(await verdict(s.db, unscoped)).toEqual({ ok: false, reason: "role_validation_failed", error_code: "42883" });
});

test("real tree: schemaVerdict reads `expected` once; a property swapped after the first SQL await changes nothing", async () => {
  const s = await prefixDatabase();
  await runTarget(s.db, s);
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  const held = await heldScope(s.split.held, s.binding.manifest.steps);
  const prefix: ExpectedSchema = { ...full, names: full.names.filter((n) => !s.split.held.includes(n)), generation: s.independent, held };
  // The caller's object is mutated in place once the FIRST awaited statement has
  // returned, i.e. after the provenance check and before any read of the swapped value
  // that a post-await re-read would see.
  const swapped = async (swap: (e: ExpectedSchema) => void) => {
    const expected: ExpectedSchema = { ...prefix, names: [...prefix.names], shas: { ...prefix.shas } };
    let statements = 0;
    const racing: Transact = (work) =>
      transact(s.db)((tx) =>
        work({
          ...tx,
          query: (async (text: string, params?: unknown[]) => {
            const r = await tx.query(text, params as never);
            if (++statements === 1) swap(expected);
            return r;
          }) as typeof tx.query,
        }),
      );
    await s.db.exec("SET ROLE history_rt");
    try {
      return await schemaVerdict(expected, racing);
    } finally {
      await s.db.exec("RESET ROLE");
      expect(statements).toBeGreaterThan(1);
    }
  };
  expect(await verdict(s.db, prefix)).toEqual({ ok: true });
  // Swapped to undefined: the captured legit scope still applies, ok:true (a re-read
  // would make the gate strict, 42883, for the absent held functions).
  expect(await swapped((e) => { e.held = undefined; })).toEqual({ ok: true });
  // Swapped to a different registered scope (one held name is also an image step, a
  // re-read would be release_target_held_mismatch): the captured scope applies, ok:true.
  const ledgered = prefix.names.filter((n) => n.startsWith("upstream:")).at(-1)!;
  const other = await heldScope([...s.split.held, ledgered]);
  expect(await verdict(s.db, { ...prefix, held: other }))
    .toEqual({ ok: false, reason: "role_validation_failed", error_code: "release_target_held_mismatch" });
  expect(await swapped((e) => { e.held = other; })).toEqual({ ok: true });
  // The other gate inputs are captured the same way: a swapped generation (re-read:
  // validation_pending), names (re-read: schema_pending), shas without a held step
  // (re-read: release_target_held_mismatch) or dbMode change nothing.
  expect(await swapped((e) => { e.generation = full.generation; })).toEqual({ ok: true });
  expect(await swapped((e) => { e.names = full.names; })).toEqual({ ok: true });
  expect(await swapped((e) => { e.names.push(s.split.held[0]!); })).toEqual({ ok: true });
  const { [s.split.held[0]!]: _dropped, ...shas } = prefix.shas!;
  expect(await swapped((e) => { e.shas = shas; })).toEqual({ ok: true });
  expect(await swapped((e) => { delete e.shas![s.split.held[0]!]; })).toEqual({ ok: true });
  expect(await swapped((e) => { e.dbMode = "supabase"; })).toEqual({ ok: true });
  // The reviewer's probe: the prefix-owned function dropped, the legit scope is strict
  // (42883). Swapping `held` to an unregistered copy that appends that signature to the
  // held 047010 entry's creates still yields the captured scope's 42883, never ok:true.
  const prefixOwned = "sessions.output_facts_state(text,text,text,text[],text)";
  await s.db.exec(`DROP FUNCTION ${prefixOwned}`);
  const strict = { ok: false, reason: "role_validation_failed", error_code: "42883" };
  expect(await verdict(s.db, prefix)).toEqual(strict);
  const stages = "upstream:20261105047010_buffered_exact_session_stages.sql";
  const forged = held.map((h) => ({ name: h.name, creates: h.name === stages ? [...h.creates, prefixOwned] : [...h.creates] }));
  expect(forged.flatMap((h) => h.creates)).toContain(prefixOwned);
  expect(await swapped((e) => { e.held = forged; })).toEqual(strict);
  // Undefined and the other registered scope: the captured scope, still 42883.
  expect(await swapped((e) => { e.held = undefined; })).toEqual(strict);
  expect(await swapped((e) => { e.held = other; })).toEqual(strict);
});

/**
 * 96bulls 0007 genuinely held (final-tree lander review MAJOR on H3 5d744101). The release target is the H2 tip, so
 * every later step is held, including 0007. Note that prefixDatabase() above ledgers the whole 96bulls lane and never
 * holds 0007.
 * - The runtime ACL install and the role validation keep the pre-cutover summary ACL for that prefix: no
 *   session_summaries_runtime view, no revoke, and phase 2 passes for the target generation.
 * - The next release applies the held steps, and the cutover ACL then holds: no base-table privilege, view SELECT.
 * - With 0007 ledgered, a missing view still refuses.
 */
const H2_TIP = "upstream:20261208010000_work_group_hosted_evidence.sql";
const CUTOVER = "96bulls:0007_summary_erase_cutover.sql";
/** A self-hosted database ledgered up to (not including) the H2 tip, 96bulls through 0006: 0007 is pending. */
async function heldCutoverPrefix() {
  const db = await realDb();
  const names = await schemaNames();
  const tail = [...names.slice(names.indexOf(H2_TIP)).filter((n) => n.startsWith("upstream:")), CUTOVER];
  const setup = (await plan(SELFHOSTED)).filter((s) => !tail.includes(s.name) && !s.name.startsWith("verify:"));
  // Setup ledgers the H2 prefix (its own closing checks may refuse; every step commits in its own transaction).
  await runMigrations(client(db), { profile: { ...SELFHOSTED, verify: false }, steps: setup }).catch(() => {});
  const have = new Set(await ledger(db));
  expect(have.has(H2_TIP)).toBe(false);
  expect(have.has(CUTOVER)).toBe(false);
  expect(have.has("96bulls:0006_summary_regeneration.sql")).toBe(true);
  const split = migrationTargetSplit(names.map((name) => ({ name, pending: !have.has(name) })), H2_TIP);
  expect(split.held).toContain(CUTOVER);
  expect(split.held).toContain("upstream:20261208030000_operator_erase_unverified_receipts.sql");
  const { anchor } = await snapshotBinding(split.held, H2_TIP);
  const run = () => runMigrations(client(db), {
    profile: SELFHOSTED, target: H2_TIP, expectedPending: split.expectedPending,
    targetGeneration: anchor.targetGeneration, targetBinding: bindingOf(anchor),
  });
  return { db, names, split, anchor, run };
}
test("real tree: 96bulls 0007 held by an H2-tip release target keeps the pre-cutover summary ACL; the next release applies the cutover", async () => {
  const { db, names, split, anchor, run } = await heldCutoverPrefix();
  const result = await run();
  expect(result.held).toEqual(split.held);
  expect(await marker(db)).toEqual([{ generation: anchor.targetGeneration, status: "pass" }]);
  // The prefix's summary ACL is the pre-cutover one: the base table, no view.
  const priv = async (rel: string, p: string) =>
    (await db.query<{ ok: boolean }>("SELECT has_table_privilege('history_rt', $1, $2) ok", [rel, p])).rows[0]!.ok;
  expect(await exists(db, "sessions.session_summaries_runtime")).toBe(false);
  for (const p of ["SELECT", "INSERT", "UPDATE", "DELETE"]) expect(await priv("sessions.session_summaries", p)).toBe(true);

  // The next release applies every held step; the cutover ACL holds after it.
  const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "selfhosted" };
  const last = split.held.at(-1)!;
  const tailSplit = migrationTargetSplit(names.map((name) => ({ name, pending: split.held.includes(name) })), last);
  const next = await runMigrations(client(db), { profile: SELFHOSTED, target: last, expectedPending: tailSplit.expectedPending, targetGeneration: full.generation });
  expect(next).toMatchObject({ applied: split.held.length, held: [] });
  expect(await marker(db)).toEqual([{ generation: full.generation, status: "pass" }]);
  expect(await exists(db, "sessions.session_summaries_runtime")).toBe(true);
  for (const p of ["SELECT", "INSERT", "UPDATE", "DELETE"]) expect(await priv("sessions.session_summaries", p)).toBe(false);
  expect(await priv("sessions.session_summaries_runtime", "SELECT")).toBe(true);

  // 0007 ledgered (not held) and its view missing: the role validation refuses, nothing passes.
  await db.exec("DROP VIEW sessions.session_summaries_runtime");
  expect(await failure(runMigrations(client(db), { profile: SELFHOSTED }))).not.toBeNull();
  expect(await exists(db, "sessions.session_summaries_runtime")).toBe(false);
});

test("real tree: with 96bulls 0007 held, an excess runtime grant on session_summaries refuses in the read-only preflight (ledger and marker unchanged)", async () => {
  const { db, run } = await heldCutoverPrefix();
  // An excess direct grant on the base table. The full-tree cutover rules would tolerate it in the pre phase (the
  // installer revokes the table there); with 0007 held nothing revokes it, so the held scope must refuse it up front.
  await db.exec("GRANT TRUNCATE ON sessions.session_summaries TO history_rt");
  const ledgerBefore = await ledger(db);
  const markerBefore = await marker(db);
  expect(await failure(run())).toBe("runtime_role_unsafe");
  expect(await ledger(db)).toEqual(ledgerBefore);
  expect(await ledger(db)).not.toContain(H2_TIP);
  expect(await marker(db)).toEqual(markerBefore);
  // Without the excess grant, the same held run passes (the control's only difference).
  await db.exec("REVOKE TRUNCATE ON sessions.session_summaries FROM history_rt");
  expect((await run()).held).toContain(CUTOVER);
  expect(await ledger(db)).toContain(H2_TIP);
});

/**
 * Full-H2 rollback of 96bulls 0007 (layered-sessions-pipeline decision 256127339607453696; lander fixes 256129372223676416):
 * the guarded operator artifact supabase/operations/hoopdb_0007_summary_erase_cutover_rollback.sql, the upstream downs,
 * then the ORIGINAL H2 migrator (main b55656d1, imported from a temporary git worktree, run normally with no target), then
 * the reapply to H3. Catalog fingerprints (sessions relations, functions with body hashes and ACLs, triggers, policies,
 * ledger) must equal a fresh pure-H2 reference after the H2 migrator and the original H3 after the reapply. The artifact
 * proves the whole path eligible before any drop, so every refusal leaves the 7 objects, the ledger and the marker.
 */
const H2_COMMIT = "b55656d16d06c3954015af6770aefb3232f249b9";
/** The single owner transaction: the 0007 artifact and the three pinned upstream downs (src/hoopdb/rollback-0007.ts). */
const ROLLBACK_TXN = combinedRollbackSql(REPO_ROOT);
const H3_STEPS = ["upstream:20261208011000_work_group_evidence_catch_up.sql", "upstream:20261208012000_work_group_evidence_bootstrap_activation.sql",
  "upstream:20261208030000_operator_erase_unverified_receipts.sql", "96bulls:0007_summary_erase_cutover.sql"];
const runSql = async (db: PGlite, sql: string) => {
  try { await db.exec(sql); } catch (error) { await db.exec("ROLLBACK").catch(() => {}); throw error; }
};
const fingerprint = async (db: PGlite) => (await db.query<{ f: string }>(`SELECT md5(string_agg(x, E'\n' ORDER BY x)) f FROM (
  SELECT concat_ws(' ', 'rel', c.relname::text, c.relkind::text, c.relacl::text) x FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
   WHERE n.nspname='sessions' AND c.relkind IN ('r','v','m','p','S')
  UNION ALL SELECT concat_ws(' ', 'fn', p.oid::regprocedure::text, md5(p.prosrc), p.prosecdef::text, p.proacl::text)
   FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname IN ('sessions','hoopdb_boundary')
  UNION ALL SELECT concat_ws(' ', 'evt', e.evtname::text, e.evtevent::text, e.evtfoid::regprocedure::text, e.evtenabled::text) FROM pg_event_trigger e
  UNION ALL SELECT concat_ws(' ', 'trg', t.tgrelid::regclass::text, t.tgname::text, t.tgfoid::regprocedure::text) FROM pg_trigger t
   JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='sessions' AND NOT t.tgisinternal
  UNION ALL SELECT concat_ws(' ', 'pol', p.polrelid::regclass::text, p.polname::text) FROM pg_policy p
  UNION ALL SELECT concat_ws(' ', 'ledger', name::text, sha256::text) FROM sessions.__96bulls_migrations) s`)).rows[0]!.f;
const cutoverObjects = async (db: PGlite) => (await db.query<{ n: number }>(`SELECT
  (to_regclass('sessions.session_summaries_runtime') IS NOT NULL)::int
  + (to_regprocedure('sessions.summary_erase_statement_gate()') IS NOT NULL)::int
  + (to_regprocedure('sessions.summary_write_fenced_v1(text,text,text,text[])') IS NOT NULL)::int
  + (to_regprocedure('sessions.summary_publish_v1(jsonb)') IS NOT NULL)::int
  + (to_regprocedure('sessions.summary_stamp_turns_v1(text,text,text,text,text,text,bigint,integer)') IS NOT NULL)::int
  + (SELECT count(*) FROM pg_trigger WHERE tgname IN ('ingest_erase_fence_summary_lock','ingest_erase_fence_verdict_lock'))::int AS n`)).rows[0]!.n;
const summaryPriv = async (db: PGlite, p: string) =>
  (await db.query<{ ok: boolean }>("SELECT has_table_privilege('history_rt','sessions.session_summaries',$1) ok", [p])).rows[0]!.ok;
/** The original H2 migrator: main b55656d1 checked out in a temporary worktree (dependencies linked), imported as is. */
type H2Tree = {
  root: string;
  runMigrations: typeof runMigrations; generation: () => Promise<string>;
  inspectReleaseBoundary: (c: MigrationClient) => Promise<unknown>;
  refreshReleaseBoundary: (c: MigrationClient, planned: unknown) => Promise<unknown>;
  runtimeRoleViolations: typeof runtimeRoleViolations;
};
async function withH2Migrator<T>(work: (h2: H2Tree) => Promise<T>): Promise<T> {
  const present = () => { try { execFileSync("git", ["-C", REPO_ROOT, "cat-file", "-e", `${H2_COMMIT}^{commit}`], { stdio: "ignore" }); return true; } catch { return false; } };
  // A depth-1 CI checkout lacks the pinned H2 commit: fetch exactly that commit (reachable from main) from origin.
  if (!present()) {
    // Bounded and non-interactive: one fixed SHA, no FETCH_HEAD write, no tags, no credential prompt, 60 s cap.
    try {
      execFileSync("git", ["-c", "credential.interactive=false", "-C", REPO_ROOT, "fetch", "--no-tags", "--no-write-fetch-head",
        "--no-recurse-submodules", "--depth=1", "origin", H2_COMMIT],
        { stdio: "ignore", timeout: 60_000, env: { ...process.env, GIT_TERMINAL_PROMPT: "0", GIT_ASKPASS: "/bin/false", SSH_ASKPASS: "/bin/false" } });
    } catch { /* offline or refused: reported below, the test fails loudly */ }
  }
  if (!present()) throw new Error(`pinned H2 commit ${H2_COMMIT} is neither in this clone nor fetchable from origin: the original-migrator proof cannot run`);
  const dir = mkdtempSync(join(tmpdir(), "h2-migrator-"));
  rmSync(dir, { recursive: true, force: true });
  execFileSync("git", ["-C", REPO_ROOT, "worktree", "add", "--detach", dir, H2_COMMIT], { stdio: "ignore" });
  try {
    for (const nm of ["node_modules", "packages/pipeline/node_modules", "packages/object-store/node_modules"])
      try { execFileSync("ln", ["-s", join(REPO_ROOT, nm), join(dir, nm)]); } catch { /* absent in this tree */ }
    const migrate = await import(join(dir, "src/hoopdb/migrate.ts"));
    const boundary = await import(join(dir, "src/hoopdb/schema-release-boundary.ts"));
    const guards = await import(join(dir, "src/hoopdb/migrate-guards.ts"));
    return await work({ root: dir, runMigrations: migrate.runMigrations, generation: migrate.generation,
      inspectReleaseBoundary: boundary.inspectReleaseBoundary, refreshReleaseBoundary: boundary.refreshReleaseBoundary,
      runtimeRoleViolations: guards.runtimeRoleViolations });
  } finally {
    execFileSync("git", ["-C", REPO_ROOT, "worktree", "remove", "--force", dir], { stdio: "ignore" });
  }
}

/**
 * The hosted (Supabase-shaped) HoopDb: the reviewed event-trigger function boundary is installed by its bootstrap, the
 * runtime role is the release contract's (bulls96_runtime), and an owner-scoped global default revoke is in place. The
 * migrator runs in either boundary profile. A plain self-hosted install has no boundary function at all, so boundary
 * parity applies to this shape only.
 */
const RT = "bulls96_runtime";
const hostedProfile = (functionBoundary: "global-default-revoke" | "event-trigger"): MigrationProfile =>
  ({ mode: "supabase", shim: false, bootstrap: false, verify: true, runtimeRole: RT, runtimeLogin: false, functionBoundary });
/** A hosted-shaped database whose boundary is the given tree's reviewed bootstrap (H2's: an H2-era install). */
async function hostedDb(boundaryTreeRoot: string): Promise<PGlite> {
  const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
  open.push(db);
  await db.exec(readFileSync(join(REPO_ROOT, "supabase/tests/supabase_shim.sql"), "utf8"));
  for (const f of SESSION_BOOTSTRAP_FILES) await db.exec(readFileSync(join(REPO_ROOT, f), "utf8"));
  await db.exec(`DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='${RT}') THEN CREATE ROLE ${RT} NOLOGIN; END IF; END $$;
    ALTER DEFAULT PRIVILEGES FOR ROLE postgres REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
    DO $$ BEGIN EXECUTE format('REVOKE TEMPORARY ON DATABASE %I FROM PUBLIC',current_database()); END $$;`);
  await db.exec(readFileSync(join(boundaryTreeRoot, "supabase/bootstrap/hoopdb_sessions_function_boundary_supabase.sql"), "utf8")
    .split("\n").filter((l) => !l.startsWith("\\")).join("\n").replaceAll(":'runtime_role'", `'${RT}'`));
  return db;
}
const boundaryBody = async (d: PGlite) => (await d.query<{ h: string | null }>(
  "SELECT md5(prosrc) h FROM pg_proc WHERE oid=to_regprocedure('hoopdb_boundary.sessions_function_boundary()')")).rows[0]?.h ?? null;
const rtPriv = async (db: PGlite, p: string) =>
  (await db.query<{ ok: boolean }>(`SELECT has_table_privilege('${RT}','sessions.session_summaries',$1) ok`, [p])).rows[0]!.ok;
/** `hoopdb-release-boundary.ts verify`'s surface/ACL check with the given release's own role guard (hosted profile). */
const verifyViolations = (db: PGlite, dir: "h2" | "h3", guard: typeof runtimeRoleViolations) =>
  releaseSurfaceViolations((text, params) => db.query(text, params), dir, RT,
    () => guard(client(db), { mode: "supabase", role: RT, login: false },
      { ledger: "sessions.__96bulls_migrations", marker: "sessions.__96bulls_role_validation" }, "post", [], {}));
const census = async (db: PGlite) => classifySurface((await db.query<{ what: string; present: boolean; trace: boolean }>(SURFACE_CENSUS_SQL)).rows);
type BoundaryTree = { inspectReleaseBoundary: H2Tree["inspectReleaseBoundary"]; refreshReleaseBoundary: H2Tree["refreshReleaseBoundary"] };
/** A tree's release boundary wrapper, under the migrator lock (as its release apply runs it). */
async function refreshBoundary(db: PGlite, tree: BoundaryTree) {
  await db.exec("SELECT pg_advisory_lock(961996,1)");
  try { await tree.refreshReleaseBoundary(client(db), await tree.inspectReleaseBoundary(client(db))); }
  finally { await db.exec("SELECT pg_advisory_unlock(961996,1)"); }
}
/** H2 install, then the H3 release: H3 wrapper under the lock, then the H3 migrator. */
async function hostedH2ThenH3(h2: H2Tree, H3: BoundaryTree, profile: MigrationProfile) {
  const db = await hostedDb(h2.root);
  await h2.runMigrations(client(db), { profile });
  await refreshBoundary(db, H3);
  await runMigrations(client(db), { profile });
  return db;
}

for (const fb of ["global-default-revoke", "event-trigger"] as const) {
  test(`real tree (hosted, ${fb}): full-H2 rollback of 96bulls 0007 via the pinned H2 boundary wrapper and migrator, then H3 again, exact boundary identities and catalog parity`, async () => {
    const H3 = await import("../schema-release-boundary.ts");
    const profile = hostedProfile(fb);
    await withH2Migrator(async (h2) => {
      const h2Generation = await h2.generation();
      // Pure-H2 reference: an H2-era install migrated by the original H2 tree.
      const ref = await hostedDb(h2.root);
      await h2.runMigrations(client(ref), { profile });
      expect(await marker(ref)).toEqual([{ generation: h2Generation, status: "pass" }]);
      const pureH2 = await fingerprint(ref);
      const h2Boundary = await boundaryBody(ref);
      expect(h2Boundary).not.toBeNull();
      // H3: the same H2 install, upgraded by this tree's release wrapper and migrator.
      const db = await hostedH2ThenH3(h2, H3, profile);
      const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "supabase" };
      expect(await marker(db)).toEqual([{ generation: full.generation, status: "pass" }]);
      const h3 = await fingerprint(db);
      const h3Boundary = await boundaryBody(db);
      expect(h3Boundary).not.toBeNull();
      expect(h3Boundary).not.toBe(h2Boundary);
      expect(await cutoverObjects(db)).toBe(7);

      // (1)+(2) ONE owner transaction: the 0007 artifact and the three upstream downs. 0007 and the H3 suffix are gone,
      //     the marker is PENDING at the H3 generation (not a verified H2), and the boundary is still H3's.
      await runSql(db, ROLLBACK_TXN);
      expect(await cutoverObjects(db)).toBe(0);
      for (const n of H3_STEPS) expect(await ledger(db)).not.toContain(n);
      expect(await marker(db)).toEqual([{ generation: full.generation, status: "pending" }]);
      expect(await boundaryBody(db)).toBe(h3Boundary);
      expect((await census(db)).state).toBe("absent");
      // A repeat is the census guard's classified no-op (whole surface absent, under the lock): nothing changes.
      const afterOnce = await fingerprint(db);
      await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: ALREADY_ROLLED_BACK_SQLSTATE });
      expect(await fingerprint(db)).toBe(afterOnce);
      if (fb === "event-trigger") {
        // The H2 migrator refuses on the H3 boundary, read-only, before any write.
        const before = await ledger(db);
        expect(await failure(h2.runMigrations(client(db), { profile }))).toBe("function_boundary_unproven");
        expect(await ledger(db)).toEqual(before);
      }
      // (3) The pinned H2 boundary wrapper under the lock, then the original H2 migrator: VERIFIED H2.
      await refreshBoundary(db, h2);
      expect(await boundaryBody(db)).toBe(h2Boundary);
      expect((await h2.runMigrations(client(db), { profile })).applied).toBe(0);
      expect(await marker(db)).toEqual([{ generation: h2Generation, status: "pass" }]);
      for (const p of ["SELECT", "INSERT", "UPDATE", "DELETE"]) expect(await rtPriv(db, p)).toBe(true);
      expect(await fingerprint(db)).toBe(pureH2);
      // verify --expect h2: surface absent, exact summary ACL, the H2 release's own role guard. An excess TRUNCATE fails.
      expect(await verifyViolations(db, "h2", h2.runtimeRoleViolations)).toEqual([]);
      expect((await census(db)).state).toBe("absent");
      await db.exec(`GRANT TRUNCATE ON sessions.session_summaries TO ${RT}`);
      expect(await verifyViolations(db, "h2", h2.runtimeRoleViolations))
        .toContain(`${RT} has excess TRUNCATE on sessions.session_summaries`);
      await db.exec(`REVOKE TRUNCATE ON sessions.session_summaries FROM ${RT}`);
      expect(await verifyViolations(db, "h2", h2.runtimeRoleViolations)).toEqual([]);
      // Any surviving named 0007 trigger, on any relation, counts against H2 absence.
      // (The helper lives in public: the hosted boundary governs CREATE FUNCTION in sessions.)
      await db.exec(`CREATE FUNCTION public.x_noop_trigger() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NULL; END$$;
        CREATE TRIGGER ingest_erase_fence_verdict_lock BEFORE INSERT ON sessions.session_index
          FOR EACH STATEMENT EXECUTE FUNCTION public.x_noop_trigger();`);
      expect(await verifyViolations(db, "h2", h2.runtimeRoleViolations))
        .toContain("H3 surface present (trigger ingest_erase_fence_verdict_lock on sessions.session_verdicts)");
      await db.exec("DROP TRIGGER ingest_erase_fence_verdict_lock ON sessions.session_index; DROP FUNCTION public.x_noop_trigger();");
      expect(await verifyViolations(db, "h2", h2.runtimeRoleViolations)).toEqual([]);
      expect(await fingerprint(db)).toBe(pureH2);
      // (4) Reapply H3: the H3 wrapper under the lock, then this tree's migrator: exact H3 again.
      await refreshBoundary(db, H3);
      expect(await boundaryBody(db)).toBe(h3Boundary);
      expect((await runMigrations(client(db), { profile })).applied).toBe(4);
      expect(await marker(db)).toEqual([{ generation: full.generation, status: "pass" }]);
      for (const p of ["SELECT", "INSERT", "UPDATE", "DELETE"]) expect(await rtPriv(db, p)).toBe(false);
      expect(await fingerprint(db)).toBe(h3);
      // verify --expect h3: complete surface, exact H3 ACL, this release's role guard. A missing 0007 trigger fails.
      expect(await verifyViolations(db, "h3", runtimeRoleViolations)).toEqual([]);
      // A DISABLED gate fails h3 exactly like a dropped one.
      await db.exec("ALTER TABLE sessions.session_verdicts DISABLE TRIGGER ingest_erase_fence_verdict_lock");
      expect(await verifyViolations(db, "h3", runtimeRoleViolations))
        .toContain("H3 surface missing (trigger ingest_erase_fence_verdict_lock on sessions.session_verdicts)");
      await db.exec("DROP TRIGGER ingest_erase_fence_verdict_lock ON sessions.session_verdicts");
      expect(await verifyViolations(db, "h3", runtimeRoleViolations))
        .toContain("H3 surface missing (trigger ingest_erase_fence_verdict_lock on sessions.session_verdicts)");
    });
  });

  test(`real tree (hosted, ${fb}, recovery): abandon after the H2 boundary refresh committed, before the H2 migrator, back to exact H3`, async () => {
    const H3 = await import("../schema-release-boundary.ts");
    const profile = hostedProfile(fb);
    await withH2Migrator(async (h2) => {
      const db = await hostedH2ThenH3(h2, H3, profile);
      const full: ExpectedSchema = { ...(await expectedSchema()), dbMode: "supabase" };
      const h3 = await fingerprint(db);
      const h3Boundary = await boundaryBody(db);
      await runSql(db, ROLLBACK_TXN);
      await refreshBoundary(db, h2);
      // NOT verified H2: the marker is pending at the H3 generation; the runtime role has no summary privilege yet.
      expect(await boundaryBody(db)).not.toBe(h3Boundary);
      expect(await marker(db)).toEqual([{ generation: full.generation, status: "pending" }]);
      expect(await rtPriv(db, "INSERT")).toBe(false);
      // Abandon: the H3 wrapper, then this tree's migrator.
      await refreshBoundary(db, H3);
      expect((await runMigrations(client(db), { profile })).applied).toBe(4);
      expect(await marker(db)).toEqual([{ generation: full.generation, status: "pass" }]);
      expect(await boundaryBody(db)).toBe(h3Boundary);
      expect(await fingerprint(db)).toBe(h3);
    });
  });
}

test("real tree: the 0007 rollback artifact proves the whole path eligible first; every refusal leaves the 7 objects, the ledger and the marker", async () => {
  const db = await realDb();
  await runMigrations(client(db), { profile: SELFHOSTED });
  const before = await fingerprint(db);
  const markerBefore = await marker(db);
  const ledgerBefore = await ledger(db);
  const refuse = async (message: string) => {
    await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000", message: expect.stringContaining(message) });
    expect(await cutoverObjects(db)).toBe(7);
    expect(await marker(db)).toEqual(markerBefore);
  };
  const UP_SHA = "e51b7d32bd1a376c2ca8871cfa89f4ca39f87ea06faffda3ddcf06847ff01a68";
  // (a) A different applied 0007 checksum.
  await db.exec(`UPDATE sessions.__96bulls_migrations SET sha256=repeat('0',64) WHERE name='${CUTOVER}'`);
  await refuse("own applied checksum required");
  await db.exec(`UPDATE sessions.__96bulls_migrations SET sha256='${UP_SHA}' WHERE name='${CUTOVER}'`);
  // (b) A later 96bulls step.
  await db.exec("INSERT INTO sessions.__96bulls_migrations(name, sha256) VALUES ('96bulls:0008_later_step.sql', repeat('1',64))");
  await refuse("a later 96bulls step is applied");
  await db.exec("DELETE FROM sessions.__96bulls_migrations WHERE name='96bulls:0008_later_step.sql'");
  // (c) A later upstream step, or an INTERMEDIATE 20261208020000 row (the 012000 down would refuse after 0007 is gone):
  //     the exact suffix above the H2 tip is checked up front.
  for (const extra of ["upstream:20261209000000_later_step.sql", "upstream:20261208020000_intermediate_step.sql"]) {
    await db.exec(`INSERT INTO sessions.__96bulls_migrations(name, sha256) VALUES ('${extra}', repeat('2',64))`);
    await refuse("the upstream suffix above the H2 tip is not exactly 011000, 012000, 030000");
    expect(await ledger(db)).toContain(extra);
    expect((await ledger(db)).length).toBe(ledgerBefore.length + 1);
    await db.exec(`DELETE FROM sessions.__96bulls_migrations WHERE name='${extra}'`);
  }
  // (d) An upstream down's applied checksum differs.
  await db.exec("UPDATE sessions.__96bulls_migrations SET sha256=repeat('3',64) WHERE name='upstream:20261208012000_work_group_evidence_bootstrap_activation.sql'");
  await refuse("own applied checksum is missing or different");
  await db.exec("UPDATE sessions.__96bulls_migrations SET sha256='fb39253bfa757a260c7c6873b560725156a43b40b7f5c7f7246c704f14746695' WHERE name='upstream:20261208012000_work_group_evidence_bootstrap_activation.sql'");
  expect(await fingerprint(db)).toBe(before);
  // (e) The readiness marker row is missing: refused (never a silent zero-row update).
  const m = (await db.query<{ generation: string; status: string }>("SELECT generation, status FROM sessions.__96bulls_role_validation WHERE name='session_directory_search_worker'")).rows[0]!;
  await db.exec("DELETE FROM sessions.__96bulls_role_validation WHERE name='session_directory_search_worker'");
  await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000", message: expect.stringContaining("exactly one readiness marker row required") });
  expect(await cutoverObjects(db)).toBe(7);
  await db.query("INSERT INTO sessions.__96bulls_role_validation(name, generation, status) VALUES ('session_directory_search_worker', $1, $2)", [m.generation, m.status]);
  expect(await marker(db)).toEqual(markerBefore);
  // (f) The worker transition was selected: the 030000 down would refuse, so the artifact refuses before any drop.
  await db.query("SELECT sessions.operator_erase_select_worker_transition_v1(true, repeat('a',64), repeat('b',64))");
  await refuse("the worker transition or its state exists; roll forward only");
  expect(await ledger(db)).toEqual(ledgerBefore);
  // (i) An object OUTSIDE the rollback depends on something one of the four steps drops: the RESTRICT drop fails (2BP01)
  //     inside the single transaction, so ALL four steps roll back, 0007 included. Zero change; the dependent is intact.
  //     Cases: a dependent on a 012000 table (fails in the third step), on a 030000-dropped column (second step), and on
  //     the 0007 runtime view (first step). A fresh H3 database (no worker transition), so the drops are actually reached.
  const depDb = await realDb();
  await runMigrations(client(depDb), { profile: SELFHOSTED });
  const depBefore = await fingerprint(depDb);
  const depLedger = await ledger(depDb);
  const depMarker = await marker(depDb);
  for (const [name, ddl] of [
    ["dep_on_catch_up_health", "CREATE VIEW sessions.dep_on_catch_up_health AS SELECT * FROM sessions.work_group_evidence_catch_up_health"],
    ["dep_on_receipt_class", "CREATE VIEW sessions.dep_on_receipt_class AS SELECT verification_class FROM sessions.session_erasure_receipts"],
    ["dep_on_runtime_view", "CREATE VIEW sessions.dep_on_runtime_view AS SELECT * FROM sessions.session_summaries_runtime"],
  ] as const) {
    await depDb.exec(ddl);
    await expect(runSql(depDb, ROLLBACK_TXN)).rejects.toMatchObject({ code: "2BP01" });
    expect(await cutoverObjects(depDb)).toBe(7);
    expect(await ledger(depDb)).toEqual(depLedger);
    expect(await marker(depDb)).toEqual(depMarker);
    expect((await depDb.query<{ n: number }>("SELECT count(*)::int n FROM pg_class WHERE oid = to_regclass($1)", [`sessions.${name}`])).rows[0]!.n).toBe(1);
    await depDb.exec(`DROP VIEW sessions.${name}`);
    expect(await fingerprint(depDb)).toBe(depBefore);
  }
  // (h) An object a down needs is missing (catch-up health, with its 012000 ledger row present): refused up front.
  const noHealth = await realDb();
  await runMigrations(client(noHealth), { profile: SELFHOSTED });
  const noHealthMarker = await marker(noHealth);
  const noHealthLedger = await ledger(noHealth);
  await noHealth.exec("DROP TABLE sessions.work_group_evidence_catch_up_health");
  await expect(runSql(noHealth, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000",
    message: expect.stringContaining(`the named rollback surface is partial (${ROLLBACK_SURFACE.length - 1} of ${ROLLBACK_SURFACE.length} exactly present, ${ROLLBACK_SURFACE.length - 1} with a trace; missing: table sessions.work_group_evidence_catch_up_health)`) });
  expect(await cutoverObjects(noHealth)).toBe(7);
  expect(await ledger(noHealth)).toEqual(noHealthLedger);
  expect(await marker(noHealth)).toEqual(noHealthMarker);
  // (g) Objects without the ledger row, and a partial object set: refused for manual review.
  const fresh = await realDb();
  await runMigrations(client(fresh), { profile: SELFHOSTED });
  const freshMarker = await marker(fresh);
  await fresh.exec(`DELETE FROM sessions.__96bulls_migrations WHERE name='${CUTOVER}'`);
  await expect(runSql(fresh, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000",
    message: expect.stringContaining(`surface is partial (${ROLLBACK_SURFACE.length - 1} of ${ROLLBACK_SURFACE.length} exactly present, ${ROLLBACK_SURFACE.length - 1} with a trace; missing: ledger ${CUTOVER})`) });
  await fresh.exec(`INSERT INTO sessions.__96bulls_migrations(name, sha256) VALUES ('${CUTOVER}', '${UP_SHA}')`);
  await fresh.exec("DROP TRIGGER ingest_erase_fence_verdict_lock ON sessions.session_verdicts");
  const missingVerdictLock = "missing: trigger ingest_erase_fence_verdict_lock on sessions.session_verdicts)";
  await expect(runSql(fresh, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000", message: expect.stringContaining(missingVerdictLock) });
  // A same-named trigger on ANOTHER relation does not stand in for it (relation-qualified census).
  await fresh.exec("CREATE TRIGGER ingest_erase_fence_verdict_lock BEFORE INSERT ON sessions.session_summaries FOR EACH STATEMENT EXECUTE FUNCTION sessions.summary_erase_statement_gate()");
  await expect(runSql(fresh, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000", message: expect.stringContaining(missingVerdictLock) });
  expect(await cutoverObjects(fresh)).toBe(7); // the name-only count is fooled; the census is not
  expect(await marker(fresh)).toEqual(freshMarker);
  expect((await census(fresh)).state).toBe("partial");
});

test("real tree: the 0007 rollback census guard: a complete rollback, then no-op only for a fully absent surface; a surviving gate function refuses", async () => {
  const db = await realDb();
  await runMigrations(client(db), { profile: SELFHOSTED });
  const ro = async () => readRollbackState((text, params) => db.query(text, params));
  const h3 = await ro();
  expect(h3.census.state).toBe("complete");
  expect(h3.ledger).toHaveLength(4);
  const h3Ledger = await ledger(db);
  // A DISABLED 0007 gate is not the reviewed gate: partial, refused, nothing changes.
  await db.exec("ALTER TABLE sessions.session_verdicts DISABLE TRIGGER ingest_erase_fence_verdict_lock");
  await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000",
    message: expect.stringContaining("missing: trigger ingest_erase_fence_verdict_lock on sessions.session_verdicts)") });
  expect((await ro()).census).toMatchObject({ state: "partial", missing: ["trigger ingest_erase_fence_verdict_lock on sessions.session_verdicts"] });
  expect(await ledger(db)).toEqual(h3Ledger);
  expect(await marker(db)).toEqual(h3.marker);
  await db.exec("ALTER TABLE sessions.session_verdicts ENABLE TRIGGER ingest_erase_fence_verdict_lock");
  // A mis-bound gate (right name and relation, wrong events): partial, refused.
  await db.exec(`DROP TRIGGER ingest_erase_fence_summary_lock ON sessions.session_summaries;
    CREATE TRIGGER ingest_erase_fence_summary_lock BEFORE INSERT ON sessions.session_summaries
      FOR EACH STATEMENT EXECUTE FUNCTION sessions.summary_erase_statement_gate();`);
  await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000",
    message: expect.stringContaining("missing: trigger ingest_erase_fence_summary_lock on sessions.session_summaries)") });
  // A CONDITIONAL gate (exact relation, function, events, level and enabled, but a WHEN predicate that is never true):
  // not the reviewed unqualified gate. Partial, refused.
  await db.exec(`DROP TRIGGER ingest_erase_fence_summary_lock ON sessions.session_summaries;
    CREATE TRIGGER ingest_erase_fence_summary_lock BEFORE INSERT OR UPDATE OR DELETE ON sessions.session_summaries
      FOR EACH STATEMENT WHEN (false) EXECUTE FUNCTION sessions.summary_erase_statement_gate();`);
  expect((await ro()).census).toMatchObject({ state: "partial", missing: ["trigger ingest_erase_fence_summary_lock on sessions.session_summaries"] });
  await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000",
    message: expect.stringContaining("missing: trigger ingest_erase_fence_summary_lock on sessions.session_summaries)") });
  expect(await ledger(db)).toEqual(h3Ledger);
  await db.exec(`DROP TRIGGER ingest_erase_fence_summary_lock ON sessions.session_summaries;
    CREATE TRIGGER ingest_erase_fence_summary_lock BEFORE INSERT OR UPDATE OR DELETE ON sessions.session_summaries
      FOR EACH STATEMENT EXECUTE FUNCTION sessions.summary_erase_statement_gate();`);
  expect((await ro()).census.state).toBe("complete");
  await runSql(db, ROLLBACK_TXN);
  const rolled = await ro();
  expect(rolled.census.state).toBe("absent");
  expect(rolled.ledger).toEqual([]);
  expect(rolled.marker).toEqual([{ generation: h3.marker[0]!.generation, status: "pending" }]);
  const absent = await fingerprint(db);
  // Fully absent: the classified no-op, nothing changes.
  await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: ALREADY_ROLLED_BACK_SQLSTATE });
  expect(await fingerprint(db)).toBe(absent);
  // A surviving 0007 gate function (ledger row, view and triggers gone): partial, refused, never "already rolled back".
  await db.exec("CREATE FUNCTION sessions.summary_erase_statement_gate() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NULL; END$$");
  const withGate = await fingerprint(db);
  await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000",
    message: expect.stringContaining(`surface is partial (1 of ${ROLLBACK_SURFACE.length} exactly present, 1 with a trace;`) });
  expect(await fingerprint(db)).toBe(withGate);
  expect((await ro()).census).toMatchObject({ state: "partial", present: ["fn sessions.summary_erase_statement_gate()"] });
  // A surviving same-named 0007 trigger on ANOTHER relation (the real one is on session_summaries) is a trace: never the
  // no-op. Partial and refused; only once it is gone is the surface absent again.
  await db.exec("DROP FUNCTION sessions.summary_erase_statement_gate()");
  await db.exec("CREATE FUNCTION sessions.x_noop_trigger() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NULL; END$$");
  await db.exec(`CREATE TRIGGER ingest_erase_fence_summary_lock BEFORE INSERT ON sessions.session_verdicts
    FOR EACH STATEMENT EXECUTE FUNCTION sessions.x_noop_trigger()`);
  expect((await ro()).census).toMatchObject({ state: "partial", present: [], traces: ["trigger ingest_erase_fence_summary_lock on sessions.session_summaries"] });
  await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: "55000",
    message: expect.stringContaining(`surface is partial (0 of ${ROLLBACK_SURFACE.length} exactly present, 1 with a trace;`) });
  await db.exec("DROP TRIGGER ingest_erase_fence_summary_lock ON sessions.session_verdicts");
  expect((await ro()).census.state).toBe("absent");
  await expect(runSql(db, ROLLBACK_TXN)).rejects.toMatchObject({ code: ALREADY_ROLLED_BACK_SQLSTATE });
});

test("0007 rollback: the backend start identity is the same instant under any session TimeZone (its text form is not)", async () => {
  const db = new PGlite();
  open.push(db);
  await db.exec("CREATE TABLE stat(backend_start timestamptz); INSERT INTO stat VALUES ('2026-12-09 02:14:14.123456+00')");
  const read = async () => (await db.query<{ us: string; txt: string }>(`SELECT ${BACKEND_START_US}::text us, backend_start::text txt FROM stat`)).rows[0]!;
  // The writer's session (UTC) and a readback session with another TimeZone (fixed offsets need no tz database).
  await db.exec("SET TIME ZONE INTERVAL '+00:00' HOUR TO MINUTE");
  const writer = await read();
  await db.exec("SET TIME ZONE INTERVAL '+05:45' HOUR TO MINUTE");
  const readback = await read();
  expect(writer.us).toBe((BigInt(Date.UTC(2026, 11, 9, 2, 14, 14)) * 1000n + 123456n).toString());
  expect(readback.us).toBe(writer.us);
  expect(readback.txt).not.toBe(writer.txt); // the comparison the lander broke: text differs across sessions
  // And it binds and compares as bigint (the liveness predicate's form).
  expect((await db.query<{ n: number }>(`SELECT count(*)::int n FROM stat WHERE ${BACKEND_START_US} = $1::bigint`, [writer.us])).rows[0]!.n).toBe(1);
});

test("0007 rollback: the settlement witness is the transaction, not the backend: in progress, then committed or aborted on the SAME retained backend", async () => {
  const db = new PGlite(); // one backend, retained across all of the transactions below (as a pooler would)
  open.push(db);
  // (No authority witness here: witness_held is false, and this test reads only the status column.)
  const status = async (xid: string) => (await db.query<{ status: string | null }>(TXN_STATUS_SQL, [xid, null, null, null, null, null])).rows[0]!.status;
  const xidOf = async () => (await db.query<{ xid: string }>(`SELECT ${TXN_ID_EXPR} AS xid`)).rows[0]!.xid;
  await db.exec("BEGIN");
  const committed = await xidOf();
  expect(await status(committed)).toBe("in progress"); // live transaction
  await db.exec("COMMIT");
  expect(await status(committed)).toBe("committed"); // completed, the backend still open
  await db.exec("BEGIN");
  const aborted = await xidOf();
  expect(await status(aborted)).toBe("in progress");
  await db.exec("ROLLBACK");
  expect(await status(aborted)).toBe("aborted");
  expect(await status(committed)).toBe("committed");
});

test("0007 rollback: the authority witness predicate sees exactly the granted (key1, key2) session lock of exactly that backend", async () => {
  const db = new PGlite();
  open.push(db);
  const pid = (await db.query<{ pid: number }>("SELECT pg_catalog.pg_backend_pid() AS pid")).rows[0]!.pid;
  const held = async (k1: number, k2: number, p = pid) =>
    (await db.query<{ held: boolean }>(`SELECT ${witnessLockExpr(1)} AS held`, [k1, k2, p])).rows[0]!.held;
  expect(await held(1234567, 7654321)).toBe(false);
  expect((await db.query<{ l: boolean }>("SELECT pg_catalog.pg_try_advisory_lock($1::int, $2::int) AS l", [1234567, 7654321])).rows[0]!.l).toBe(true);
  expect(await held(1234567, 7654321)).toBe(true);
  // Another key, the keys swapped (classid / objid order), another backend pid: not the witness.
  expect(await held(1234567, 7654322)).toBe(false);
  expect(await held(7654321, 1234567)).toBe(false);
  expect(await held(1234567, 7654321, pid + 1)).toBe(false);
  // Released (W lost): gone.
  await db.query("SELECT pg_catalog.pg_advisory_unlock($1::int, $2::int)", [1234567, 7654321]);
  expect(await held(1234567, 7654321)).toBe(false);
});
