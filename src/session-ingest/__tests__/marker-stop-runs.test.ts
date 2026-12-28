/** The marker-stop quiet observation's deploy-run check (marker-stop-runs.ts): complete paged history, every attempt of
 * every deploy, overlap against the evidence boundary and PRE, and identical attempts at POST. Fixed codes only. */
import { describe, expect, test } from "bun:test";
import { checkDeployAttemptsUnchanged, markerQuietStopAt, MARKER_STOP_RUNS_PAD_MS, readDeployAttempts, type Get } from "../marker-stop-runs.ts";

const REPO = "o/r", SHA = "a".repeat(40);
const BOUNDARY = Date.parse("2026-12-24T10:00:00Z"), PRE = BOUNDARY + 3_600_000;
const iso = (ms: number) => new Date(ms).toISOString().replace(/\.\d{3}Z$/u, "Z");

interface Att { start: number; end: number; status?: string; jobEnd?: number; jobStatus?: string; jobs?: unknown }
interface Run { id: number; title?: string; attempts?: Att[] }
/** A deploy whose attempts all ended long before the boundary. */
const oldDeploy = (id: number): Run => ({ id, attempts: [{ start: BOUNDARY - 90_000_000 - id * 1000, end: BOUNDARY - 89_000_000 - id * 1000 }] });
const plan = (id: number): Run => ({ id, title: `private-ingest plan ${SHA}` });

/** A fake GitHub API: pages of 100 (newest first, as listed), attempts per run, with optional faults. */
function github(runs: Run[], o: { totalOverride?: number; driftOnPage?: number; dropPage?: number; duplicateOnPage?: number } = {}) {
  const calls: string[] = [];
  const get: Get = async (path) => {
    calls.push(path);
    const page = /[?&]page=(\d+)/u.exec(path);
    if (path.includes("/workflows/") && page) {
      const n = Number(page[1]);
      let rows = o.dropPage === n ? [] : runs.slice((n - 1) * 100, n * 100);
      if (o.duplicateOnPage === n) rows = [...rows.slice(0, -1), runs[0]!];
      const total = o.driftOnPage === n ? runs.length + 1 : o.totalOverride ?? runs.length;
      return { total_count: total, workflow_runs: rows.map((r) => ({ id: r.id, display_title: r.title ?? `private-ingest deploy ${SHA}`, run_attempt: r.attempts?.length ?? 1 })) };
    }
    const jm = /\/runs\/(\d+)\/attempts\/(\d+)\/jobs\?per_page=100$/u.exec(path);
    if (jm) {
      const run = runs.find((r) => r.id === Number(jm[1]))!, a = run.attempts![Number(jm[2]) - 1]!;
      if (a.jobs !== undefined) return a.jobs;
      return { total_count: 2, jobs: [{ id: 1, run_attempt: Number(jm[2]), status: "completed", completed_at: iso(a.end - 5000) },
        { id: 2, run_attempt: Number(jm[2]), status: a.jobStatus ?? "completed", completed_at: iso(a.jobEnd ?? a.end) }] };
    }
    const m = /\/runs\/(\d+)\/attempts\/(\d+)$/u.exec(path);
    if (m) {
      const run = runs.find((r) => r.id === Number(m[1]))!, a = run.attempts![Number(m[2]) - 1]!;
      return { id: run.id, run_attempt: Number(m[2]), status: a.status ?? "completed", run_started_at: iso(a.start), updated_at: iso(a.end) };
    }
    throw new Error("unexpected " + path);
  };
  return { get, calls };
}
async function code(f: () => Promise<unknown> | unknown): Promise<string | null> {
  try { await f(); return null; } catch (e) { return (e as { code?: string }).code ?? "thrown"; }
}
/** 117 runs: every third a plan, the rest old deploys. */
const history = () => Array.from({ length: 117 }, (_, i) => (i % 3 === 0 ? plan(1000 + i) : oldDeploy(1000 + i)));

describe("complete history traversal", () => {
  test("a clean 117-run history: two pages, every deploy attempt read, no overlap", async () => {
    const g = github(history());
    const runs = await readDeployAttempts(g.get, REPO);
    expect(runs.totalCount).toBe(117);
    expect(runs.attempts.length).toBe(78);
    expect(g.calls.filter((c) => c.includes("/workflows/")).length).toBe(2);
    expect(g.calls.every((c) => !c.includes("created="))).toBe(true); // never a date filter
    expect(markerQuietStopAt(runs, BOUNDARY, PRE, PRE)).toEqual({ quietStopAtMs: BOUNDARY, overlap: false });
  });

  test("an overlapping deploy on page two is found: the quiet window starts at PRE", async () => {
    const h = history();
    h[110] = { id: 1110, attempts: [{ start: BOUNDARY - 30_000, end: BOUNDARY + 60_000 }] };
    const runs = await readDeployAttempts(github(h).get, REPO);
    expect(markerQuietStopAt(runs, BOUNDARY, PRE, PRE)).toEqual({ quietStopAtMs: PRE, overlap: true });
  });

  test("drift, a missing page, a duplicate, an over-long history or a wrong final count refuses", async () => {
    expect(await code(() => readDeployAttempts(github(history(), { driftOnPage: 2 }).get, REPO))).toBe("backlog_ops_marker_runs_drift");
    expect(await code(() => readDeployAttempts(github(history(), { dropPage: 2 }).get, REPO))).toBe("backlog_ops_marker_runs_missing_page");
    expect(await code(() => readDeployAttempts(github(history(), { duplicateOnPage: 2 }).get, REPO))).toBe("backlog_ops_marker_runs_duplicate");
    expect(await code(() => readDeployAttempts(github(history(), { totalOverride: 90 }).get, REPO))).toBe("backlog_ops_marker_runs_drift");
    expect(await code(() => readDeployAttempts(github(history(), { totalOverride: 6000 }).get, REPO))).toBe("backlog_ops_marker_runs_missing_page");
  });

  test("an ambiguous run title refuses: deploy classification is never guessed", async () => {
    for (const title of ["Deploy private ingest worker", `private-ingest deploy ${SHA.slice(1)}`, `private-ingest rollback ${SHA}`, ""]) {
      const h = history(); h[5] = { id: 1005, title, attempts: [{ start: 1, end: 2 }] };
      expect(await code(() => readDeployAttempts(github(h).get, REPO))).toBe("backlog_ops_marker_runs_ambiguous");
    }
  });
});

describe("attempts and overlap", () => {
  test("the exact case: started before boundary - 1 s, finished after the boundary but before PRE -> overlap", async () => {
    const runs = await readDeployAttempts(github([{ id: 1, attempts: [{ start: BOUNDARY - 5000, end: BOUNDARY + 1000 }] }]).get, REPO);
    expect(markerQuietStopAt(runs, BOUNDARY, PRE, PRE)).toEqual({ quietStopAtMs: PRE, overlap: true });
  });

  test("the deployment that supplied createdOn counts: its run ends after creating the deployment", async () => {
    // createdOn = BOUNDARY (the live deployment); its deploy run then reads back and ends 40 s later.
    const runs = await readDeployAttempts(github([{ id: 7, attempts: [{ start: BOUNDARY - 120_000, end: BOUNDARY + 40_000 }] }]).get, REPO);
    expect(markerQuietStopAt(runs, BOUNDARY, PRE, PRE).overlap).toBe(true);
  });

  test("a completed rerun of an old run is its own attempt with its own times", async () => {
    const runs = await readDeployAttempts(github([{ id: 9, attempts: [{ start: BOUNDARY - 9e7, end: BOUNDARY - 8.9e7 }, { start: BOUNDARY + 5000, end: BOUNDARY + 9000 }] }]).get, REPO);
    expect(runs.attempts.map((a) => a.attempt)).toEqual([1, 2]);
    expect(markerQuietStopAt(runs, BOUNDARY, PRE, PRE).overlap).toBe(true);
  });

  test("the 1 s pad (whole-second GitHub times): ended exactly boundary - 1 s overlaps; 2 s earlier does not", async () => {
    const at = async (end: number) => markerQuietStopAt(await readDeployAttempts(github([{ id: 3, attempts: [{ start: end - 10_000, end }] }]).get, REPO), BOUNDARY, PRE, PRE);
    expect((await at(BOUNDARY - MARKER_STOP_RUNS_PAD_MS)).overlap).toBe(true);
    expect((await at(BOUNDARY - 2 * MARKER_STOP_RUNS_PAD_MS)).overlap).toBe(false);
  });

  test("an attempt ending within the pad of PRE (or after it) refuses: it may still have been taking effect", async () => {
    for (const end of [PRE - MARKER_STOP_RUNS_PAD_MS, PRE, PRE + 5000]) {
      const runs = await readDeployAttempts(github([{ id: 4, attempts: [{ start: BOUNDARY, end }] }]).get, REPO);
      expect(await code(() => markerQuietStopAt(runs, BOUNDARY, PRE, PRE))).toBe("backlog_ops_marker_runs_overlap_pre");
    }
  });

  test("PRE's reads are slow while the clock advances: an attempt ending after PRE started (before the late PRE time) refuses", async () => {
    // The live Worker is read at PRE_START; the markers and the full deploy history take 90 s more, so PRE is recorded late.
    // An attempt that ended 60 s before that late PRE time ended DURING PRE's reads: against PRE alone it would pass.
    const PRE_START = PRE - 90_000;
    for (const end of [PRE_START - MARKER_STOP_RUNS_PAD_MS, PRE_START, PRE - 60_000, PRE - 2 * MARKER_STOP_RUNS_PAD_MS]) {
      const runs = await readDeployAttempts(github([{ id: 7, attempts: [{ start: BOUNDARY, end }] }]).get, REPO);
      expect(await code(() => markerQuietStopAt(runs, BOUNDARY, PRE, PRE_START))).toBe("backlog_ops_marker_runs_overlap_pre");
    }
    // Ending before PRE started (outside the pad) does not refuse.
    const early = await readDeployAttempts(github([{ id: 8, attempts: [{ start: BOUNDARY - 60_000, end: PRE_START - 2 * MARKER_STOP_RUNS_PAD_MS }] }]).get, REPO);
    expect(await code(() => markerQuietStopAt(early, BOUNDARY, PRE, PRE_START))).toBe(null);
  });

  test("a PRE start after the PRE time, or a non-integer one, refuses", async () => {
    for (const start of [PRE + 1, Number.NaN, 1.5])
      expect(await code(() => markerQuietStopAt({ totalCount: 0, attempts: [] }, BOUNDARY, PRE, start))).toBe("backlog_ops_marker_runs_times");
  });

  test("an unfinished attempt, at any creation time, refuses", async () => {
    for (const status of ["in_progress", "queued", "waiting", "requested", "pending"])
      expect(await code(() => readDeployAttempts(github([{ id: 5, attempts: [{ start: 1e12, end: 1e12 + 1, status }] }]).get, REPO))).toBe("backlog_ops_marker_runs_in_flight");
  });

  test("missing or ambiguous attempt times refuse", async () => {
    const bad = (attempt: Record<string, unknown>): Get => async (p) => p.includes("/workflows/")
      ? { total_count: 1, workflow_runs: [{ id: 6, display_title: `private-ingest deploy ${SHA}`, run_attempt: 1 }] }
      : { id: 6, run_attempt: 1, status: "completed", run_started_at: iso(BOUNDARY), updated_at: iso(BOUNDARY + 1000), ...attempt };
    for (const a of [{ run_started_at: null }, { updated_at: undefined }, { updated_at: "soon" }, { updated_at: iso(BOUNDARY - 1000) }, { run_attempt: 2 }, { id: 99 }])
      expect(await code(() => readDeployAttempts(bad(a), REPO))).toBe("backlog_ops_marker_runs_ambiguous");
  });

  test("PRE before the boundary refuses", async () => {
    expect(await code(() => markerQuietStopAt({ totalCount: 0, attempts: [] }, BOUNDARY, BOUNDARY - 1, BOUNDARY - 1))).toBe("backlog_ops_marker_runs_times");
  });
});

describe("end time: max(updated_at, every job's completed_at)", () => {
  test("a job completing after the attempt's updated_at moves the end later (and so into overlap)", async () => {
    const runs = await readDeployAttempts(github([{ id: 11, attempts: [{ start: BOUNDARY - 60_000, end: BOUNDARY - 30_000, jobEnd: BOUNDARY + 2000 }] }]).get, REPO);
    expect(runs.attempts[0]!.endedMs).toBe(BOUNDARY + 2000);
    expect(markerQuietStopAt(runs, BOUNDARY, PRE, PRE).overlap).toBe(true);
  });
  test("a job not completed refuses; a job without completed_at or an incomplete jobs listing refuses", async () => {
    expect(await code(() => readDeployAttempts(github([{ id: 12, attempts: [{ start: 1e12, end: 1e12 + 1000, jobStatus: "in_progress" }] }]).get, REPO)))
      .toBe("backlog_ops_marker_runs_in_flight");
    const job = (id: unknown, extra: Record<string, unknown> = {}) => ({ id, status: "completed", completed_at: iso(1e12), ...extra });
    for (const jobs of [{ total_count: 1, jobs: [{ id: 1, status: "completed" }] }, { total_count: 3, jobs: [job(1)] }, { jobs: [] }, null,
      { total_count: 0, jobs: [] },                                   // empty: an attempt with no jobs is ambiguous
      { total_count: 2, jobs: [job(1), job(1)] },                     // duplicate job id
      { total_count: 1, jobs: [job(undefined)] },                     // no job id
      { total_count: 1, jobs: [job(1, { run_attempt: 2 })] },          // a job of another attempt
      { total_count: 100, jobs: Array.from({ length: 100 }, (_, i) => job(i + 1)) }]) // a full page: more may exist
      expect(await code(() => readDeployAttempts(github([{ id: 13, attempts: [{ start: 1e12, end: 1e12 + 1000, jobs }] }]).get, REPO))).toBe("backlog_ops_marker_runs_jobs");
  });
});

describe("POST: identical attempts", () => {
  test("unchanged passes; a new plan run changes nothing", async () => {
    const pre = await readDeployAttempts(github(history()).get, REPO);
    const post = await readDeployAttempts(github([plan(5000), ...history()]).get, REPO);
    expect(await code(() => checkDeployAttemptsUnchanged(pre, post))).toBeNull();
  });
  test("a new deploy attempt, a rerun, or a changed end time refuses", async () => {
    const pre = await readDeployAttempts(github(history()).get, REPO);
    const h1 = history(); h1.unshift({ id: 6000, attempts: [{ start: PRE - 1e7, end: PRE - 9e6 }] });
    const h2 = history(); h2[1] = { id: 1001, attempts: [...oldDeploy(1001).attempts!, { start: PRE + 1000, end: PRE + 2000 }] };
    const h3 = history(); h3[1] = { id: 1001, attempts: [{ ...oldDeploy(1001).attempts![0]!, end: oldDeploy(1001).attempts![0]!.end + 1000 }] };
    for (const h of [h1, h2, h3])
      expect(await code(async () => checkDeployAttemptsUnchanged(pre, await readDeployAttempts(github(h).get, REPO)))).toBe("backlog_ops_marker_runs_changed");
  });
});
