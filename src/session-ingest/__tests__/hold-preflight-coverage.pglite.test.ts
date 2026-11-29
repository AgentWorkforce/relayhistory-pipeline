/**
 * holdPreflight's coverage read (accepted-stage-export.ts PREFLIGHT_COVERAGE) against the REAL 062340 schema: every
 * migration applied (privacy-authority-support authorityFixture). The pre-flight's own tests stand in for this
 * function on a schema that ends at 047020; this pins the name, the signature and the answer on the real one.
 */
import { afterEach, expect, setDefaultTimeout, test } from "bun:test";
import { PREFLIGHT_COVERAGE } from "../accepted-stage-export.ts";
import { authorityFixture } from "./privacy-authority-support.ts";

setDefaultTimeout(180_000);
const open: Array<() => unknown> = [];
afterEach(async () => { for (const c of open.splice(0).reverse()) await c(); });

test("PREFLIGHT_COVERAGE on the real 062340 schema: covered after the apply; a new coverage period still counts as started", async () => {
  const f = await authorityFixture();
  open.push(f.close);
  const covered = async () => (await f.db.query<{ covered: boolean }>(PREFLIGHT_COVERAGE)).rows[0]!.covered;
  expect(await covered()).toBe(true); // 062340's apply wrote 'started'
  // A permitted truncate restarts coverage: coverage_start() is the new period's start, still NOT NULL (the bind, not
  // the pre-flight, then checks it reaches the hold's install).
  await f.db.query("INSERT INTO sessions.ingest_org_erasure_history_coverage (kind) VALUES ('truncated')");
  expect(await covered()).toBe(true);
  // A down records 'ended' after the latest 'started': coverage_start() is NULL, so the pre-flight refuses uncovered.
  await f.db.query("INSERT INTO sessions.ingest_org_erasure_history_coverage (kind) VALUES ('ended')");
  expect(await covered()).toBe(false);
});

test("the verifier's SQL texts run against the REAL 062320 hold, 062340 history and coverage, and the 062560 design's drain-lease table", async () => {
  const { readFileSync } = await import("node:fs");
  const { join } = await import("node:path");
  const { VERIFY_COVERAGE, VERIFY_HISTORY_AFTER, VERIFY_HOLD, VERIFY_SNAPSHOT, VERIFY_TOKEN } = await import("../accepted-stage-export.ts");
  const f = await authorityFixture();
  open.push(f.close);
  await f.db.exec("CREATE TABLE IF NOT EXISTS sessions.__96bulls_migrations(name text PRIMARY KEY, sha256 text)");
  for (const slot of ["upstream:20261105062320_ingest_org_admission_fences.sql", "upstream:20261105062340_ingest_org_erasure_history.sql"])
    await f.db.query("INSERT INTO sessions.__96bulls_migrations(name) VALUES($1) ON CONFLICT DO NOTHING", [slot]);
  const org = "org-verify-a";
  const epoch = (await f.db.query<{ e: string }>("SELECT sessions.ingest_org_admission_hold_install($1, gen_random_uuid())::text AS e", [org])).rows[0]!.e;
  await f.db.exec(readFileSync(join(import.meta.dir, "../../../docs/design/062560-cutover-effect-visibility.sql"), "utf8"));
  await f.db.query("SELECT sessions.cutover_drain_lease_register($1, 7)", [org]);
  await f.db.exec("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
  try {
    expect((await f.db.query<{ state: string; post_seal: boolean }>(VERIFY_HOLD, [org])).rows).toEqual([{ state: "held", post_seal: false }]); // not sealed yet
    expect((await f.db.query<{ token: string }>(VERIFY_TOKEN, [org])).rows).toEqual([{ token: "7" }]);
    expect((await f.db.query<{ snapshot: string }>(VERIFY_SNAPSHOT)).rows[0]!.snapshot).toMatch(/^\d+:\d+:/);
    expect((await f.db.query<{ start: unknown }>(VERIFY_COVERAGE)).rows[0]!.start).not.toBeNull();
    expect((await f.db.query<{ n: number }>(VERIFY_HISTORY_AFTER, [org, "2000-01-01T00:00:00Z"])).rows).toEqual([{ n: 0 }]);
  } finally { await f.db.exec("ROLLBACK"); }
  await f.db.query("SELECT pg_sleep(0.003)");
  await f.db.query("SELECT sessions.ingest_org_admission_hold_seal($1,$2::uuid,$3)", [org, epoch, "b".repeat(64)]);
  await f.db.query("SELECT pg_sleep(0.002)"); // post_seal is strict (sealed_at < the verifier's transaction start)
  expect((await f.db.query<{ state: string; post_seal: boolean }>(VERIFY_HOLD, [org])).rows).toEqual([{ state: "sealed", post_seal: true }]);
});
