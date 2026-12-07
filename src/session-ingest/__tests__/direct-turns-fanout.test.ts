import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { isObjectStoreError, ObjectStoreError, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import { directTurnFenceProbeKeys, drainDirectTurnFences } from "../direct-turns-fanout.ts";
import { s3LedgerObjects } from "../ledger-s3.ts";
import type { SqlRun } from "../ledger-sql.ts";
import { s3PublicationOrigin } from "../publication-origin.ts";
import { parseRearmKey } from "../rearm-sweeper.ts";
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
