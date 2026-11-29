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
