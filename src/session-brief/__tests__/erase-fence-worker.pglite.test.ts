/**
 * The worker with SESSION_ERASE_FENCE_ENFORCED on and off, over PGlite with every migration and the real
 * operator erase functions. The erase runs whole at a chosen point of the tick; the overlapping-transaction
 * races are in erase-fence.postgres.test.ts. Flag off, statement for statement: regen-golden.test.ts.
 */
import { afterEach, describe, expect, setDefaultTimeout, test } from "bun:test";
import type { PGlite } from "@electric-sql/pglite";
import { captureLogs, recording } from "../../shared/__tests__/golden.ts";
import { briefConfig } from "../config.ts";
import { SessionAnalysisProviderError } from "../engine/transport.ts";
import { database, hoopDb } from "./harness.ts";
import { NOTHING, PLANTED, eraseBegin, erasePurge, keyOf, residue, worker, type Key } from "./erase-fence-support.ts";

setDefaultTimeout(120_000);
const open: PGlite[] = [];
afterEach(async () => {
  while (open.length) await open.pop()!.close();
});

async function setup() {
  const pg = await database();
  open.push(pg);
  const { db, log } = recording(hoopDb(pg));
  const asIngest = async (run: () => Promise<unknown>) => {
    await pg.exec("SET ROLE bulls96_session_ingest");
    try {
      await run();
    } finally {
      await pg.exec("RESET ROLE");
    }
  };
  const begin = (k: Key) => asIngest(() => eraseBegin(pg, k));
  const erase = async (k: Key) => {
    await begin(k);
    await asIngest(() => erasePurge(pg, k));
  };
  return { pg, statements: log, begin, erase, ...worker(pg, db) };
}
const OFF = {};
const count = async (pg: PGlite, sql: string) => (await pg.query<{ n: number }>(`SELECT count(*)::int AS n ${sql}`)).rows[0]!.n;

describe("setting", () => {
  test("off when unset, empty or 0; on for 1; anything else refuses startup", () => {
    for (const v of [undefined, "", "0"]) expect(briefConfig({ SESSION_ERASE_FENCE_ENFORCED: v })).not.toHaveProperty("eraseFenceEnforced");
    expect(briefConfig({ SESSION_ERASE_FENCE_ENFORCED: "1" }).eraseFenceEnforced).toBe(true);
    for (const v of ["true", "on", " 1"]) expect(() => briefConfig({ SESSION_ERASE_FENCE_ENFORCED: v })).toThrow(/SESSION_ERASE_FENCE_ENFORCED/);
  });
});

describe("no erase", () => {
  test("on and off give the same outcomes and rows; off runs no fence statement", async () => {
    const run = async (config: { eraseFenceEnforced?: true }) => {
      const s = await setup();
      const k = keyOf("plain");
      const results: unknown[] = [];
      await s.upload(k);
      const from = s.statements.length;
      results.push(await s.tick(config)); // generated
      await s.upload(k, { revision: 2 });
      results.push(await s.tick(config)); // the same input: reused
      await s.pg.exec("UPDATE sessions.session_briefs SET brief_fingerprint = repeat('0', 64)");
      for (const revision of [3, 4]) {
        await s.upload(k, { revision });
        s.model.next.push(new SessionAnalysisProviderError("model_rate_limited", true));
        results.push(await s.tick(config)); // retrying
        s.model.next.push(new SessionAnalysisProviderError("model_auth_failed", false));
        await s.due(k);
        results.push(await s.tick(config)); // failed
      }
      await s.upload(k, { revision: 5 });
      results.push(await s.tick({ ...config, throttleSeconds: 600 } as never)); // throttled
      await s.due(k);
      results.push(await s.tick({ ...config, sessionDailyCap: 1 } as never)); // rate_limited
      await s.upload(keyOf("swept"), { arm: false });
      results.push(await s.tick({ ...config, sweepSeconds: 60 } as never)); // swept and generated
      const rows = (await s.pg.query(`SELECT b.session_id, b.status, b.error, b.revision, b.title, b.description, w.attempts, w.lease_id, w.last_error,
          d.title AS directory_title, d.short_summary, a.attempts AS admitted
        FROM sessions.session_briefs b LEFT JOIN sessions.session_brief_wakeups w USING (org_id, workspace_id, harness, session_id)
        LEFT JOIN sessions.session_directory d USING (org_id, workspace_id, harness, session_id)
        LEFT JOIN sessions.session_brief_attempts a USING (org_id, workspace_id, harness, session_id) ORDER BY 1`)).rows;
      return { results, rows, sql: JSON.stringify(s.statements.slice(from)) };
    };
    const off = await run({}), on = await run({ eraseFenceEnforced: true });
    expect(off.results).toEqual([{ generated: 1 }, { reused: 1 }, { retrying: 1 }, { failed: 1 }, { retrying: 1 }, { failed: 1 },
      { throttled: 1 }, { rate_limited: 1 }, { generated: 1 }]);
    expect(on.results).toEqual(off.results);
    expect(on.rows).toEqual(off.rows);
    for (const marker of ["961996", "operator-write", "session_erasure_fences", "ISOLATION LEVEL"]) {
      expect(off.sql).not.toContain(marker);
      expect(on.sql).toContain(marker);
    }
  });
});

describe("erased", () => {
  test("while the model runs: the answer, the failure and the retry are all dropped, with no text logged", async () => {
    const s = await setup();
    const { result, lines } = await captureLogs(async () => {
      const results: unknown[] = [];
      for (const [id, error] of [["answer", null], ["failure", new SessionAnalysisProviderError("model_auth_failed", false)],
        ["retry", new SessionAnalysisProviderError("model_rate_limited", true)]] as const) {
        const k = keyOf(id);
        await s.upload(k);
        if (error) s.model.next.push(error);
        s.model.during = () => s.erase(k);
        results.push(await s.tick());
        expect(await residue(s.pg, k)).toEqual(NOTHING);
        // Nothing arms it again.
        await s.tick({ eraseFenceEnforced: true, sweepSeconds: 60 });
        expect(await residue(s.pg, k)).toEqual(NOTHING);
      }
      return results;
    });
    expect(result).toEqual([{ erased: 1 }, { erased: 1 }, { retrying: 1 }]);
    expect(s.model.requests).toHaveLength(3);
    const logged = JSON.stringify(lines);
    expect(logged).toContain("operator_session_erased");
    for (const text of [PLANTED, "fix the build", s.model.reply.title, s.model.reply.description]) expect(logged).not.toContain(text);
  });

  test("after the claim and before admission: the model is never called", async () => {
    const s = await setup();
    const k = keyOf("early");
    await s.upload(k, { canonical: "early-logical" });
    // The fence alone, on the canonical id only: every pointer is still live, so only the fence can stop it.
    await s.pg.exec("INSERT INTO sessions.session_erasure_fences VALUES ('org-a','ws-a','claude','early-logical')");
    expect(await s.tick()).toEqual({ erased: 1 });
    expect(s.model.requests).toEqual([]);
    expect(await residue(s.pg, k)).toMatchObject({ briefs: 0, wakeups: 0, attempts: 0, summaries: 0 });
  });

  test("a stored brief is not reused once its canonical session is fenced", async () => {
    const s = await setup();
    const k = keyOf("reuse");
    await s.upload(k, { canonical: "reuse-logical" });
    expect(await s.tick()).toEqual({ generated: 1 });
    await s.upload(k, { revision: 2 });
    await s.pg.exec("INSERT INTO sessions.session_erasure_fences VALUES ('org-a','ws-a','claude','reuse-logical')");
    expect(await s.tick()).toEqual({ erased: 1 });
    expect(await count(s.pg, "FROM sessions.session_briefs WHERE revision = 2")).toBe(0);
  });

  test("a wakeup left by a fenced but failed erase is removed instead of filling the batch", async () => {
    const s = await setup();
    await s.upload(keyOf("stuck"));
    await s.pg.exec("INSERT INTO sessions.session_erasure_fences VALUES ('org-a','ws-a','claude','stuck')");
    await s.upload(keyOf("healthy"));
    expect(await s.tick({ eraseFenceEnforced: true, batch: 1 })).toEqual({});
    expect(await s.tick({ eraseFenceEnforced: true, batch: 1 })).toEqual({ generated: 1 });
    expect(await residue(s.pg, keyOf("stuck"))).toMatchObject({ briefs: 0, wakeups: 0 });
  });
});

describe("deleted and uploaded again at the same revision while the model runs", () => {
  const recreate = async (config: { eraseFenceEnforced?: true }) => {
    const s = await setup();
    const k = keyOf("again");
    await s.upload(k);
    s.model.during = async () => {
      await s.pg.exec("UPDATE sessions.session_index SET deleted_at = now()");
      await s.upload(k);
    };
    const result = await s.tick(config);
    return { s, k, result, left: await residue(s.pg, k) };
  };
  test("on: the old claim's result is stale, and the new wakeup is briefed on its own", async () => {
    const { s, k, result, left } = await recreate({ eraseFenceEnforced: true });
    expect(result).toEqual({ stale: 1 });
    expect(left).toMatchObject({ briefs: 0, wakeups: 1, summaries: 0 });
    expect(await s.tick()).toEqual({ generated: 1 });
    expect(await residue(s.pg, k)).toMatchObject({ briefs: 1, wakeups: 0 });
  });
  test("off: unchanged, the equal revision still admits it", async () => {
    expect((await recreate(OFF)).result).toEqual({ generated: 1 });
  });
});

describe("undecidable", () => {
  test("a missing guard claims nothing; one ambiguous session is left to its lease and the rest go on", async () => {
    const s = await setup();
    await s.upload(keyOf("odd"));
    await s.pg.exec("ALTER TABLE sessions.session_briefs DISABLE TRIGGER operator_erase_metadata_guard");
    await expect(s.tick()).rejects.toMatchObject({ code: "brief_erase_fence_guard_missing" });
    expect(s.model.requests).toEqual([]);
    expect(await count(s.pg, "FROM sessions.session_brief_wakeups WHERE lease_id IS NULL AND attempts = 0")).toBe(1);
    await s.pg.exec("ALTER TABLE sessions.session_briefs ENABLE TRIGGER operator_erase_metadata_guard");

    await s.pg.exec(`INSERT INTO sessions.session_index SELECT (jsonb_populate_record(i, jsonb_build_object(
        'machine_id', 'gone-' || n, 'canonical_session_id', 'other-' || n, 'deleted_at', now()))).*
      FROM sessions.session_index i, generate_series(1, 4) n WHERE i.session_id = 'odd'`);
    await s.upload(keyOf("fine"));
    expect(await s.tick()).toEqual({ retrying: 1, generated: 1 });
    expect(await residue(s.pg, keyOf("odd"))).toMatchObject({ briefs: 0, wakeups: 1, attempts: 0 });
  });
});
