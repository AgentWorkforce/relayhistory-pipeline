// One owner-only scheduler tick. Off unless INGEST_BOOKKEEPING_CLEANUP_ENABLED is exactly "true".
// Pass a one-line JSON object with ownerUrl over stdin from the scheduler's secret provider.
// See docs/packets/ingest-bookkeeping-cleanup-reclaim.md for invocation and resume semantics.
import { readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import pg from "pg";
import {
  assertCursor, BookkeepingCleanupError, parseCleanupArgs, redactedReason, runBookkeepingCleanup,
  type CleanupQuery,
} from "../../src/session-ingest/bookkeeping-cleanup.ts";
import { ownerClientConfig } from "../../src/shared/owner-pg-config.ts";

const TICK_MS = 10_000;
const TICK_ROWS = 5_000;
const enabled = process.env.INGEST_BOOKKEEPING_CLEANUP_ENABLED === "true";

async function readOwnerUrl(): Promise<string> {
  let input = "";
  process.stdin.setEncoding("utf8");
  for await (const chunk of process.stdin) {
    input += chunk;
    if (input.length > 16_384) break;
    const newline = input.indexOf("\n");
    if (newline === -1) continue;
    try {
      const ownerUrl: unknown = JSON.parse(input.slice(0, newline))?.ownerUrl;
      if (typeof ownerUrl === "string" && ownerUrl) return ownerUrl;
    } catch {
      // Do not include the supplied line in any error.
    }
    break;
  }
  throw new BookkeepingCleanupError("owner_url_required");
}

async function tick(): Promise<void> {
  const started = performance.now();
  const args = parseCleanupArgs(process.argv.slice(2));
  const checkpoint = process.env.INGEST_BOOKKEEPING_CLEANUP_CHECKPOINT;
  const mode = args.execute ? "execute" : "dry-run";
  if (checkpoint && args.after !== null) throw new BookkeepingCleanupError("checkpoint_and_after");
  if (checkpoint) {
    let saved: { phase?: unknown; mode?: unknown; after?: unknown } | null;
    try {
      saved = JSON.parse(readFileSync(checkpoint, "utf8"));
    } catch (e) {
      if ((e as { code?: string }).code !== "ENOENT") throw new BookkeepingCleanupError("checkpoint_read");
      saved = { phase: args.phase, mode, after: null };
    }
    if (!saved || saved.phase !== args.phase || saved.mode !== mode || !Object.hasOwn(saved, "after")) {
      throw new BookkeepingCleanupError("checkpoint_shape");
    }
    assertCursor(args.phase, saved.after);
    args.after = saved.after;
  }

  let client: pg.Client | undefined;
  let expired = false;
  const timer = setTimeout(() => {
    expired = true;
    if (client) void client.end().catch(() => {});
    else process.stdin.destroy();
  }, Math.max(1, TICK_MS - (performance.now() - started)));
  try {
    const ownerUrl = await readOwnerUrl();
    if (expired) throw new BookkeepingCleanupError("time_cap");
    const c = new pg.Client({ ...ownerClientConfig(ownerUrl, "96bulls-bookkeeping-cleanup"), connectionTimeoutMillis: 3000 });
    client = c;
    c.on("error", () => {});
    await c.connect();
    const sql = {
      async transaction<T>(work: (q: CleanupQuery) => Promise<T>): Promise<T> {
        await c.query(args.execute ? "BEGIN ISOLATION LEVEL READ COMMITTED" : "BEGIN READ ONLY");
        try {
          const result = await work((sql, params) => c.query(sql, params));
          await c.query("COMMIT");
          return result;
        } catch (e) {
          await c.query("ROLLBACK").catch(() => {});
          throw e;
        }
      },
    };
    const budgetMs = Math.floor(TICK_MS - (performance.now() - started));
    if (budgetMs < 1) throw new BookkeepingCleanupError("time_cap");
    const report = await runBookkeepingCleanup({ sql, ...args, maxRows: TICK_ROWS, budgetMs });
    if (checkpoint) {
      const pending = checkpoint + "." + crypto.randomUUID();
      writeFileSync(pending, JSON.stringify({ phase: args.phase, mode, after: report.resumeFrom }) + "\n", { flag: "wx", mode: 0o600 });
      try {
        renameSync(pending, checkpoint);
      } catch (e) {
        unlinkSync(pending);
        throw e;
      }
    }
    console.log(JSON.stringify({ event: "ingest_bookkeeping_cleanup", ...report }));
  } catch (e) {
    if (expired) throw new BookkeepingCleanupError("time_cap");
    throw e;
  } finally {
    clearTimeout(timer);
    if (client && !expired) await client.end().catch(() => {});
  }
}

if (enabled) {
  try {
    await tick();
  } catch (e) {
    console.log(JSON.stringify({ event: "ingest_bookkeeping_cleanup", refused: redactedReason(e) }));
    process.exitCode = 1;
  }
} else {
  console.log(JSON.stringify({ event: "ingest_bookkeeping_cleanup", mode: "disabled" }));
}
