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

test("five denied leases retry behind a healthy writer already waiting for a slot", async () => {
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

    // Simulate a healthy job arriving during the failed writers' 60-second leases.
    await enqueue(tenant.userId, 30);
    await db.exec(`UPDATE sessions.ingest_direct_turn_fanout
      SET lease_until=clock_timestamp()-interval '1 second' WHERE lease_token IS NOT NULL`);
    await expect(drain()).rejects.toThrow("direct_turn_fanout_unavailable");
    expect(attempted).toHaveLength(10);
    expect(attempted[5]).toBe(healthyKeys.fence);
    expect((await pending()).rows).toEqual(leased);
    expect(await store.head(objectKey(healthyKeys.rearm(TURN_ORIGIN_ID, "codex", "fixture-session")))).toBeDefined();
    expect((await db.query("SELECT 1 FROM sessions.ingest_direct_turn_fanout_checkpoint")).rows).toEqual([]);
  } finally {
    await fixture.close();
  }
}, 15_000);
