import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { isObjectStoreError, objectKey, ObjectStoreError, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import { directTurnFenceProbeKeys, drainDirectTurnFences } from "../direct-turns-fanout.ts";
import { s3LedgerObjects } from "../ledger-s3.ts";
import type { SqlRun } from "../ledger-sql.ts";
import { s3PublicationOrigin } from "../publication-origin.ts";
import { parseRearmKey } from "../rearm-sweeper.ts";
import { TURN_ORIGIN_ID } from "../turns.ts";
import { directTurnsFixture } from "./direct-turns-fixture.ts";
import { VersionedMemoryStore } from "./versioned-store.ts";

test("an empty queue needs successful scoped conditional S3 writes and readback to checkpoint", async () => {
  const origin = s3PublicationOrigin({ provider: "s3", bucket: "fixture-bucket", region: "us-east-1", keyRoot: "fixture-root" });
  const target = { ...origin, origin, generation: "a".repeat(64) };
  const keys = directTurnFenceProbeKeys(target.keyRoot, origin.sha256);
  expect(parseRearmKey(target.keyRoot, keys[2]!)).toBeNull();
  const base = new VersionedMemoryStore();
  expect(() => s3LedgerObjects(base, target.keyRoot).keysFor({
    orgId: ".direct-turn-fence-probe", workspaceId: "probe", userId: "probe",
  })).toThrow("ledger_tenant_not_a_segment");
  const deny = () => new ObjectStoreError("unauthorized", "s3", "fixture 403", { status: 403 });
  const writes: Array<{ key: string; create: boolean; digest: string }> = [];
  let blocked = true;
  const store = new Proxy(base, {
    get(target, property) {
      if (property === "getObject") return async (key: Parameters<ObjectStore["getObject"]>[0]) => {
        try { return await target.getObject(key); }
        catch (error) {
          if (isObjectStoreError(error, "not_found")) throw deny();
          throw error;
        }
      };
      if (property === "put") return async (...args: Parameters<ObjectStore["put"]>) => {
        const [key, body, options] = args;
        if (key === keys[2] && blocked) throw deny();
        expect(keys).toContain(key);
        expect(!!options?.ifMatch !== !!options?.ifNoneMatch).toBe(true);
        writes.push({ key, create: options?.ifNoneMatch === true, digest: createHash("sha256").update(body).digest("hex") });
        return target.put(...args);
      };
      const method = Reflect.get(target, property);
      return typeof method === "function" ? method.bind(target) : method;
    },
  });
  const checkpoints: Array<{ probeSha256: string }> = [];
  const run: SqlRun = async (sql, args) => {
    if (sql.includes("_claim(")) return { rows: [{ jobs: [] }] };
    if (!sql.includes("_checkpoint(")) throw Error("unexpected fixture query");
    checkpoints.push(JSON.parse(String(args[0])));
    return { rows: [{ ready: true }] };
  };
  const drain = () => drainDirectTurnFences(run, store, target, new AbortController().signal, 5);
  await expect(drain()).rejects.toThrow("direct_turn_fanout_unavailable");
  expect(writes).toHaveLength(2);
  expect(checkpoints).toEqual([]);

  blocked = false;
  expect(await drain()).toBe(0);
  expect(writes.slice(-3).filter(({ create }) => create).map(({ key }) => key)).toEqual([keys[2]]);
  expect(checkpoints).toEqual([{
    originSha256: origin.sha256, generation: target.generation, probeSha256: writes.at(-1)!.digest,
  }]);
  expect(await drain()).toBe(0);
  expect(writes.slice(-3).every(({ create }) => !create)).toBe(true);
  expect(checkpoints[1]!.probeSha256).not.toBe(checkpoints[0]!.probeSha256);
});

test("five denied jobs back off while a healthy writer finishes on the next tick", async () => {
  const tenant = { orgId: "fixture-org", workspaceId: "fixture-workspace", userId: "healthy-writer" };
  const fixture = await directTurnsFixture(tenant);
  const { db, store, target, origin, run } = fixture;
  try {
    const enqueue = (userId: string, ageSeconds: number) => db.query(`
      INSERT INTO sessions.ingest_direct_turn_fanout
        (org_id,workspace_id,user_id,source,session_id,origin_sha256,queued_at)
      VALUES ($1,$2,$3,'codex','fixture-session',$4,clock_timestamp()-make_interval(secs=>$5))
    `, [tenant.orgId, tenant.workspaceId, userId, origin.sha256, ageSeconds]);
    const pending = () => db.query(`SELECT user_id,queued_at,lease_token IS NOT NULL AS leased
      FROM sessions.ingest_direct_turn_fanout ORDER BY user_id`);
    const retryDelay = async () => (await db.query(`SELECT DISTINCT
      extract(epoch FROM retry_at-lease_until)::int AS seconds
      FROM sessions.ingest_direct_turn_fanout WHERE lease_token IS NOT NULL`)).rows;
    const handoffAge = async () => (await run("SELECT sessions.ingest_direct_turn_handoff_age($1::jsonb) AS seconds", [
      JSON.stringify({ generation: target.generation, originSha256: origin.sha256 }),
    ])).rows[0]?.seconds as number;
    const writers = Array.from({ length: 5 }, (_, i) => ({ ...tenant, userId: `denied-writer-${i+1}` }));
    const denied = new Set(writers.map((writer) => s3LedgerObjects(store, target.keyRoot).keysFor(writer).fence));
    for (const writer of writers) await enqueue(writer.userId, 180);
    const attempted: string[] = [];
    const healthyKeys = s3LedgerObjects(store, target.keyRoot).keysFor(tenant);
    const scoped = new Proxy(store, {
      get(target, property) {
        if (property === "put") return async (...args: Parameters<ObjectStore["put"]>) => {
          if (denied.has(args[0]) || args[0] === healthyKeys.fence) attempted.push(args[0]);
          if (denied.has(args[0])) throw new ObjectStoreError("unauthorized", "s3", "fixture 403", { status: 403 });
          return target.put(...args);
        };
        const method = Reflect.get(target, property);
        return typeof method === "function" ? method.bind(target) : method;
      },
    });
    const drain = () => drainDirectTurnFences(run, scoped, target, new AbortController().signal, 5);

    await expect(drain()).rejects.toThrow("direct_turn_fanout_unavailable");
    expect(attempted).toHaveLength(5);
    expect(new Set(attempted)).toEqual(denied);
    const leased = (await pending()).rows;
    expect(leased).toHaveLength(5);
    expect(leased.every((row) => row.leased === true)).toBe(true);
    expect(await retryDelay()).toEqual([{ seconds: 60 }]);
    expect(await handoffAge()).toBeGreaterThanOrEqual(180);
    expect((await db.query("SELECT 1 FROM sessions.ingest_direct_turn_fanout_checkpoint")).rows).toEqual([]);

    // The minute tick can run after the lease expires and before backoff ends.
    await enqueue(tenant.userId, 30);
    await db.exec(`UPDATE sessions.ingest_direct_turn_fanout
      SET lease_until=lease_until-interval '61 seconds',retry_at=retry_at-interval '61 seconds'
      WHERE lease_token IS NOT NULL`);
    expect(await drain()).toBe(1);
    expect(attempted.slice(5)).toEqual([healthyKeys.fence]);
    expect((await pending()).rows).toEqual(leased);
    expect(await handoffAge()).toBeGreaterThanOrEqual(180);
    expect(await store.head(objectKey(healthyKeys.rearm(TURN_ORIGIN_ID, "codex", "fixture-session")))).toBeDefined();

    const checkpoint = () => db.query("SELECT completed_at FROM sessions.ingest_direct_turn_fanout_checkpoint");
    const ready = (await checkpoint()).rows;
    expect(ready).toHaveLength(1);
    for (const seconds of [180, 420, 420]) {
      await db.exec(`UPDATE sessions.ingest_direct_turn_fanout
        SET lease_until=now()-interval '2 seconds',retry_at=now()-interval '1 second'`);
      await expect(drain()).rejects.toThrow("direct_turn_fanout_unavailable");
      expect(await retryDelay()).toEqual([{ seconds }]);
      expect((await pending()).rows).toEqual(leased);
      expect((await checkpoint()).rows).toEqual(ready);
    }
  } finally {
    await fixture.close();
  }
}, 15_000);
