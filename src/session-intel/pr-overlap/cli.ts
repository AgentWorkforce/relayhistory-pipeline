/**
 *   bun run src/session-intel/pr-overlap/cli.ts pass   --repo <owner/name>[,...] --out <private dir> [--judge <command> [--judge-arg <arg>]...]
 *   bun run src/session-intel/pr-overlap/cli.ts report --out <private dir>
 *   bun run src/session-intel/pr-overlap/cli.ts request --repo <owner/name> --events <private events.jsonl> --out <private dir> [--judge ...]
 *
 * `request` replays injected events (pull requests and work requests, one JSON object a line) and records what a
 * request-time warning would have said. It reads nothing from the network.
 *
 * `pass` reads GitHub through the operator's own `gh` login (pull request lists only), appends to a private log outside
 * this repository, and exits. It never comments, labels or posts. The first pass only records where it starts.
 */
import { execFileSync } from "node:child_process";
import { appendFileSync, existsSync, realpathSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { assertPrivateFile, lockDir, outsideRoot, privateDir, readPrivate, writePrivate } from "../cloud-harvest/private-fs.ts";
import { runJudge } from "./judge.ts";
import { pass, type Entry, type LivePr } from "./shadow.ts";
import { requestPass, type Event, type RequestEntry } from "./request.ts";

const ROOT = realpathSync(resolve(dirname(fileURLToPath(import.meta.url)), "../../.."));
const FIELDS = "number,title,body,createdAt,closedAt,files,changedFiles";
/** Recent pull requests of any state: the open ones to compare with, and enough history to know what is rare. */
export const LISTED = 300;

interface Raw { number: number; title: string; body: string | null; createdAt: string; closedAt: string | null; files: Array<{ path: string }> | null; changedFiles: number }
export const live = (r: Raw): LivePr => ({ number: r.number, title: r.title, body: r.body ?? "", createdAt: r.createdAt, closedAt: r.closedAt, files: (r.files ?? []).map((f) => f.path), filesComplete: (r.files ?? []).length === r.changedFiles });
function list(repo: string): LivePr[] {
  const get = (state: string) => JSON.parse(execFileSync("gh", ["pr", "list", "-R", repo, "--state", state, "--limit", String(LISTED), "--json", FIELDS], { encoding: "utf8", maxBuffer: 256 * 1024 * 1024 })) as Raw[];
  const open = get("open");
  if (open.length >= LISTED) throw new Error(`${repo}: ${LISTED} or more open pull requests; the comparison would be partial`);
  return [...new Map([...get("all"), ...open].map((r) => [r.number, live(r)])).values()];
}
export function readLog(path: string): Entry[] {
  if (!existsSync(path)) return [];
  const text = readPrivate(path);
  if (text && !text.endsWith("\n")) throw new Error("the shadow log ends in a partial record; check it before running again");
  return text.split("\n").slice(0, -1).map((l) => JSON.parse(l) as Entry);
}
export function report(log: Entry[]) {
  const n = (f: (e: Entry) => boolean) => log.filter(f).length;
  return { seen: log.length, scored: n((e) => e.status === "scored"), alone: n((e) => e.status === "alone"), late: n((e) => e.status === "late"), partial: n((e) => e.status === "partial"),
    candidates: n((e) => e.candidate), unjudged: n((e) => e.candidate && e.verdict === null), wouldWarn: n((e) => e.wouldWarn === true) };
}

async function main(): Promise<void> {
  const { values, positionals } = parseArgs({ allowPositionals: true, options: { repo: { type: "string" }, out: { type: "string" }, events: { type: "string" }, judge: { type: "string" }, "judge-arg": { type: "string", multiple: true } } });
  if (!values.out || !["pass", "report", "request"].includes(positionals[0] ?? "")) throw new Error("usage: pass|report|request --out <private dir> [--repo <owner/name>,...] [--events <file>]");
  const dir = privateDir(outsideRoot(values.out, ROOT)), path = join(dir, "log.jsonl"), statePath = join(dir, "state.json");
  if (positionals[0] === "report") { console.log(JSON.stringify(report(readLog(path)))); return; }
  if (positionals[0] === "request") {
    if (!values.repo || !/^[\w.-]+\/[\w.-]+$/u.test(values.repo) || !values.events) throw new Error("request takes --repo <owner/name> and --events <file>");
    const text = readPrivate(values.events), events = text.split("\n").filter(Boolean).map((l) => JSON.parse(l) as Event);
    const out = join(dir, "requests.jsonl"), release = lockDir(dir);
    try {
      const done = new Set((existsSync(out) ? readPrivate(out).split("\n").filter(Boolean).map((l) => JSON.parse(l) as RequestEntry) : []).filter((e) => e.repo === values.repo).map((e) => `${e.session}@${e.at}`));
      const argv = values.judge ? [values.judge, ...(values["judge-arg"] ?? [])] : null;
      assertPrivateFile(out);
      const wrote = await requestPass({ repo: values.repo, events, done, judge: argv ? (t) => runJudge(argv, t) : null, write: (e) => appendFileSync(out, JSON.stringify(e) + "\n", { mode: 0o600 }) });
      console.log(JSON.stringify({ repo: values.repo, wrote }));
    } finally { release(); }
    return;
  }
  const repos = (values.repo ?? "").split(",").filter(Boolean);
  if (!repos.length || !repos.every((r) => /^[\w.-]+\/[\w.-]+$/u.test(r))) throw new Error("--repo takes owner/name, comma separated");
  const release = lockDir(dir);
  try {
    const state = (existsSync(statePath) ? JSON.parse(readPrivate(statePath)) : {}) as Record<string, string>;
    const log = readLog(path);
    const argv = values.judge ? [values.judge, ...(values["judge-arg"] ?? [])] : null;
    for (const repo of repos) {
      const now = new Date().toISOString();
      if (!state[repo]) { state[repo] = now; writePrivate(statePath, JSON.stringify(state)); console.log(JSON.stringify({ repo, started: now })); continue; }
      assertPrivateFile(path);
      const wrote = await pass({ repo, since: state[repo], now, prs: list(repo), done: new Set(log.filter((e) => e.repo === repo).map((e) => e.pr)),
        judge: argv ? (text) => runJudge(argv, text) : null, write: (e) => appendFileSync(path, JSON.stringify(e) + "\n", { mode: 0o600 }) });
      console.log(JSON.stringify({ repo, wrote }));
    }
  } finally { release(); }
}
if (import.meta.main) main().catch((e: unknown) => { console.error(e instanceof Error ? e.message : "shadow pass failed"); process.exit(1); });
