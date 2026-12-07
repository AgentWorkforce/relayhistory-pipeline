import { expect, mock, test } from "bun:test";
import { zstdDecompressSync } from "node:zlib";
import { isObjectStoreError, objectKey, ObjectStoreError, type ObjectStore } from "../../../packages/object-store/src/index.ts";
import type { SemanticBoundedSql } from "../../search-features/semantic-copy-postgres.ts";
import { canonicalSnapshot, type CanonicalPointer } from "../../session-read-api/canonical.ts";
import { SYNC_SCOPE, TURN_FENCE_CAPABILITY_PATH, TURN_FENCE_HEADER } from "../app.ts";
import { directTurnPublisher } from "../direct-turns-candidate.ts";
import { drainDirectTurnFences } from "../direct-turns-fanout.ts";
import { directTurnStager, directTurnStageWitness } from "../direct-turns-stage.ts";
import { directTurnsRuntime } from "../direct-turns-runtime.ts";
import { directTurnReadback } from "../direct-turns-readback.ts";
import { acceptDirectTurns, type DirectTurnPublication } from "../direct-turns-commit.ts";
import { DIRECT_TURNS_BATCH_PATH, receiveDirectTurns } from "../direct-turns.ts";
import { isDeleted, s3ControlMirror, s3Ledger, s3LedgerKeys, s3LedgerObjects } from "../ledger-s3.ts";
import { sqlLedger, sqlTurnFence } from "../ledger-sql.ts";
import { collectPublicationObject, publicationGcLedger } from "../publication-gc.ts";
import { s3PublicationOrigin } from "../publication-origin.ts";
import { parseTurnBatch, turnRecordId, TURN_ORIGIN_ID } from "../turns.ts";
import { prepareDelivery } from "../vendor/delivery/prepare.ts";
import vector from "./fixtures/relayhistory-turn-batch.json";
import { directTurnsFixture } from "./direct-turns-fixture.ts";
import { signedHeaders, SIGNING_KEY } from "./support.ts";

const tenant = { orgId: "org-a", workspaceId: "ws-a", userId: "user-a" };
const scope = { ...tenant, source: "claude", sessionId: "sess-fixture" };
const receivedAt = new Date("2026-11-07T10:00:00.000Z");

async function authenticatedReader(fixture: Awaited<ReturnType<typeof directTurnsFixture>>) {
  const audience = "https://g6-read.example.test";
  const issuer = "https://g6-relayauth.example.test";
  const jwks = issuer + "/jwks";
  const algorithm = { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" };
  const keys = await crypto.subtle.generateKey(algorithm, true, ["sign", "verify"]) as CryptoKeyPair;
  const jwk = { ...await crypto.subtle.exportKey("jwk", keys.publicKey), alg: "RS256", kid: "g6-fixture", use: "sig" };
  const base64 = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const now = Math.floor(Date.now() / 1000);
  const claims = { iss: issuer, aud: [audience], sub: "agent_relayhistory_assertion", iat: now, exp: now + 60,
    org: tenant.orgId, wks: tenant.workspaceId, sponsorId: tenant.userId, scopes: ["rth:read"], meta: { tokenClass: "relayhistory_assertion" } };
  const encoded = base64({ alg: jwk.alg, kid: jwk.kid }) + "." + base64(claims);
  const signature = await crypto.subtle.sign(algorithm.name, keys.privateKey, new TextEncoder().encode(encoded));
  const token = encoded + "." + Buffer.from(signature).toString("base64url");
  return async (sessionId = scope.sessionId) => {
    const network = globalThis.fetch;
    globalThis.fetch = (async (url: RequestInfo | URL) => {
      if (String(url) !== jwks) throw new Error("unexpected external request");
      return Response.json({ keys: [jwk] });
    }) as typeof fetch;
    try {
      return await fixture.read(new Request(`${audience}/v1/sessions/${sessionId}/turns?workspace=${scope.workspaceId}`, {
        headers: { authorization: `Bearer ${token}` },
      }), { audience, issuer, jwks });
    } finally {
      globalThis.fetch = network;
    }
  };
}

test("an S3 commit can resume its original SQL publication and update the exact indexed pointer", async () => {
  const fixture = await directTurnsFixture(tenant);
  const { db, store, origin, target, inRole, run, consent } = fixture;
  try {
    const handoffAge = async (originSha256 = origin.sha256) => (await run(
      "SELECT sessions.ingest_direct_turn_handoff_age($1::jsonb) AS seconds",
      [JSON.stringify({ generation: target.generation, originSha256 })],
    )).rows[0]?.seconds as number;
    const managedPurgeAge = async (originSha256 = origin.sha256) => (await run(
      "SELECT sessions.ingest_managed_turn_purge_age($1::jsonb) AS seconds",
      [JSON.stringify({ generation: target.generation, originSha256 })],
    )).rows[0]?.seconds as number;
    await sqlTurnFence(run).registerTurnSessions({ tenant, sessions: [[scope.source, scope.sessionId]] });
    const setConsent = (mode: "all" | "selected") => fixture.setConsent(mode, receivedAt.getTime());
    await setConsent("all");

    const signal = new AbortController().signal;
    const pointers = async () => (await db.query<CanonicalPointer>(`
      SELECT org_id,workspace_id,user_id,harness,session_id,machine_id,storage_provider,bucket,
        manifest_key,manifest_etag,encode(content_sha256,'hex') AS content_sha256,raw_format,revision,deleted_at
      FROM sessions.session_index
      WHERE (org_id,workspace_id,harness,session_id)=($1,$2,$3,$4)
    `, [tenant.orgId, tenant.workspaceId, scope.source, scope.sessionId])).rows;
    const snapshot = async () => canonicalSnapshot({
      pointers, store: store, provider: "s3", bucket: origin.bucket,
      prefix: { PIPELINE_KEY_PREFIX: origin.keyRoot, PIPELINE_ORG_FROM_PREFIX: "true" },
      decompress: (bytes) => new Uint8Array(zstdDecompressSync(bytes)),
    }, scope);
    const stageImages = directTurnStager(run, target, store, signal, () => receivedAt);
    const readCurrent = directTurnReadback(run, target, store, signal);
    const publish = directTurnPublisher(run, target);
    const wrongOrigin = s3PublicationOrigin({
      provider: "s3", bucket: origin.bucket, region: origin.region, keyRoot: origin.keyRoot, endpoint: "https://other-origin.example.test",
    });
    const publishWrongOrigin = directTurnPublisher(run, { ...target, origin: wrongOrigin });
    let deferPublication = true;
    let revokeAfterLanding = false;
    const tokens: string[] = [];
    const stage = mock<DirectTurnPublication["stage"]>(async (batch, records, claimToken) => {
      await stageImages(batch, records, claimToken);
      if (revokeAfterLanding) await setConsent("selected");
    });
    const publication: DirectTurnPublication = {
      stage,
      async authorizeCommit() {},
      async withPublicationBarrier(batch, work) {
        return work({
          readCurrent: () => readCurrent(batch),
          async recover(token) {
            tokens.push(token);
            if (deferPublication) return false;
            if (tokens.length === 2) {
              await expect(publishWrongOrigin(batch, token, signal)).rejects.toMatchObject({ code: "40001" });
              expect(await publish(batch, crypto.randomUUID(), signal)).toBe(false);
            }
            const result = await publish(batch, token, signal);
            expect(await publish(batch, token, signal)).toBe(result);
            return result;
          },
        });
      },
    };
    const initial = await prepareDelivery(tenant, parseTurnBatch(vector, tenant));
    let lostRevision = true;
    let lostBatchCas = true;
    const stagedWitness = directTurnStageWitness(run, target, signal);
    const ledgerStore = new Proxy(store, { get(target, property) {
      if (property === "put") return async (...args: Parameters<ObjectStore["put"]>) => {
        if (lostRevision && String(args[0]).includes("/ledger/revisions/")) {
          lostRevision = false;
          throw Error("fixture: only one revision shard landed");
        }
        if (lostBatchCas && String(args[0]).includes("/ledger/batches/") &&
          JSON.parse(new TextDecoder().decode(args[1])).state === "committed") {
          lostBatchCas = false;
          throw Error("fixture: lost request after revision index merge");
        }
        return target.put(...args);
      };
      const method = Reflect.get(target, property);
      return typeof method === "function" ? method.bind(target) : method;
    } });
    const ingest = () => acceptDirectTurns(s3Ledger(ledgerStore, origin.keyRoot, {
      resumeStagedWrite: (input, token) => stagedWitness(input, token, false),
    }), publication);
    const runtime = directTurnsRuntime({
      signingKey: SIGNING_KEY, run, target, store, signal, stoppedByMarker: true,
    });
    const expireHead = async () => {
      const { rows } = await db.query<{ build_attempt_token: string }>(
        `UPDATE sessions.ingest_publication_heads SET build_lease_until=now()-interval '1 minute'
        WHERE (org_id,workspace_id,user_id,source,session_id)=($1,$2,$3,$4,$5) RETURNING build_attempt_token`,
        [tenant.orgId, tenant.workspaceId, tenant.userId, scope.source, scope.sessionId],
      );
      const generation = rows[0]!.build_attempt_token;
      await db.query("UPDATE sessions.ingest_direct_turn_candidates SET lease_until=now()-interval '1 minute' WHERE generation=$1", [generation]);
      return generation;
    };
    const encoder = new TextEncoder();
    const send = (wire?: typeof vector, accept = ingest(), writer = tenant) => {
      const body = wire ? encoder.encode(JSON.stringify(wire)) : new Uint8Array();
      const method = wire ? "POST" : "GET";
      const path = wire ? DIRECT_TURNS_BATCH_PATH : TURN_FENCE_CAPABILITY_PATH;
      const headers = signedHeaders({ ...writer, scopes: [SYNC_SCOPE] }, method, path,
        body, SIGNING_KEY, Math.floor(receivedAt.getTime() / 1000));
      return receiveDirectTurns(new Request(new URL(path, "https://turns-direct.internal"), {
        method, headers: { ...headers, ...(wire ? { "content-type": "application/json" } : {}) },
        ...(wire ? { body } : {}),
      }), "true", async () => ({
        ...runtime, uploadConsent: { store: consent, nowMs: () => receivedAt.getTime() },
        accept, nowMs: () => receivedAt.getTime(),
      }));
    };
    const cleanupUnavailable = await send();
    expect(cleanupUnavailable.status).toBe(503);
    expect(cleanupUnavailable.headers.has(TURN_FENCE_HEADER)).toBe(false);
    expect(await handoffAge()).toBe(0);
    await expect(run("SELECT sessions.ingest_direct_turn_fanout_checkpoint($1::jsonb)", [
      JSON.stringify({ generation: target.generation, originSha256: origin.sha256 }),
    ])).rejects.toMatchObject({ code: "22023" });
    expect(await drainDirectTurnFences(run, store, target, signal, 10)).toBe(0);
    const get = await authenticatedReader(fixture);
    const preflight = await get();
    expect(preflight.status).toBe(501);
    expect(preflight.headers.get("x-relayhistory-workspace-id")).toBe(tenant.workspaceId);
    expect(await preflight.json()).toMatchObject({ error: { reason: "turns_no_pointers" } });
    await setConsent("selected");
    const beforeConsent = store.versions();
    const refusedConsent = await send(vector, runtime.accept);
    expect(refusedConsent.status).toBe(503);
    expect(await refusedConsent.json()).toMatchObject({ error: { code: "upload_consent_required" } });
    expect(store.versions()).toEqual(beforeConsent);
    await setConsent("all");
    const started = performance.now();
    const capability = await send();
    expect(capability.status).toBe(204);
    expect(capability.headers.get(TURN_FENCE_HEADER)).toBe("registered-v1");
    const receipt = async (wire: typeof vector, accept = ingest()) => {
      const response = await send(wire, accept);
      expect(response.status).toBe(200);
      expect(response.headers.get(TURN_FENCE_HEADER)).toBe("registered-v1");
      expect(response.headers.get("x-relay-turn-storage")).toBe("s3-canonical-v1");
      expect(response.headers.has("x-relay-admission")).toBe(false);
      expect(await response.json()).toMatchObject({
        acceptanceLevel: "durable", batchId: wire.batch.batch_id, receiptId: expect.any(String),
        acceptedRevisionIds: wire.batch.records.map(({ revision_id }) => revision_id), unsupportedRevisionIds: [],
      });
    };
    const readTurns = async (...content: string[]) => {
      const response = await get();
      expect(response.status).toBe(200);
      expect(response.headers.get("x-relayhistory-workspace-id")).toBe(tenant.workspaceId);
      expect(await response.json()).toMatchObject({ sessionId: scope.sessionId, turns: content.map((value) => ({ content: value })) });
    };
    await expect(ingest()(tenant, initial)).rejects.toMatchObject({ name: "LedgerUnavailableError" });
    await expect(ingest()(tenant, initial)).rejects.toMatchObject({ name: "LedgerUnavailableError" });
    expect(await ingest()(tenant, initial)).toBe("pending");
    expect(await pointers()).toEqual([]);
    expect(stage).toHaveBeenCalledTimes(1);

    await expireHead();
    deferPublication = false;
    await receipt(vector);
    await readTurns(...vector.batch.records.map(({ payload }) => payload.content));
    expect(stage).toHaveBeenCalledTimes(1);
    expect(tokens.slice(0, 2)).toEqual([stage.mock.calls[0]![2], stage.mock.calls[0]![2]]);
    const firstPointer = (await pointers())[0]!;
    expect(firstPointer).toMatchObject({ revision: 1, manifest_etag: expect.any(String) });
    const base = "SELECT sessions.ingest_direct_turn_base_origin($1::jsonb,$2,$3) AS result";
    const baseInput = { generation: target.generation, tenant, source: scope.source, sessionId: scope.sessionId };
    const ownBase = await run(base, [JSON.stringify(baseInput), origin.provider, origin.sha256]);
    expect(ownBase.rows[0]!.result).toMatchObject({ revision: "2", pointer: {
      manifest_key: firstPointer.manifest_key, manifest_etag: firstPointer.manifest_etag,
    } });
    await expect(run(base, [JSON.stringify({ ...baseInput, tenant: { ...tenant, userId: "unregistered-writer" } }),
      origin.provider, origin.sha256])).rejects.toMatchObject({ code: "40001" });

    const first = vector.batch.records[0]!;
    const updateWire = (revision: number, content: string) => ({
      ...vector, batch: { ...vector.batch, batch_id: `fixture-update-${revision}`, records: [{
        ...first, revision, revision_id: `turnrev:fixture-update:${revision}`, payload: { ...first.payload, content },
      }] },
    });
    const update = (revision: number, content: string) =>
      prepareDelivery(tenant, parseTurnBatch(updateWire(revision, content), tenant));
    await receipt(updateWire(first.revision + 1, "G6 update"));
    expect(performance.now() - started).toBeLessThan(25_000);
    await readTurns("G6 update", vector.batch.records[1]!.payload.content);
    const secondPointer = (await pointers())[0]!;
    expect(secondPointer).toMatchObject({ revision: 2, machine_id: firstPointer.machine_id });
    expect(secondPointer.manifest_key).not.toBe(firstPointer.manifest_key);
    expect((await snapshot()).rows.filter(({ table }) => table === "conversation_turns")
      .sort((a, b) => Number(a.row.turn_index) - Number(b.row.turn_index)).map(({ row }) => row.content))
      .toEqual(["G6 update", vector.batch.records[1]!.payload.content]);
    expect(await ingest()(tenant, initial)).toBe("superseded");

    const noReceipt = async (wire: ReturnType<typeof updateWire>, status: 409 | 503) => {
      const response = await send(wire);
      expect(response.status).toBe(status);
      expect(response.headers.has(TURN_FENCE_HEADER)).toBe(false);
      expect(response.headers.has("x-relay-turn-storage")).toBe(false);
      const refusal = await response.json();
      expect(refusal).not.toHaveProperty("receiptId");
      expect(refusal).toMatchObject({ error: { code: status === 409 ? "turn_revision_superseded" : "delivery_unavailable" } });
    };

    // GC takes the expired, committed candidate while its bytes are still present.
    const collected = updateWire(first.revision + 2, "collector wins");
    deferPublication = true;
    await noReceipt(collected, 503);
    const collectedGeneration = await expireHead();
    const claim = await run("SELECT sessions.ingest_publication_gc_claim_origin($1::jsonb,$2,$3) AS result", [
      JSON.stringify({ generation: target.generation, bucket: origin.bucket, region: origin.region, keyRoot: origin.keyRoot, limit: 100 }),
      origin.provider, origin.sha256,
    ]);
    expect(claim.rows[0]!.result).toMatchObject({
      tickets: expect.arrayContaining([expect.objectContaining({ uploadGeneration: collectedGeneration })]),
    });
    deferPublication = false;
    await noReceipt(collected, 503);
    expect(await pointers()).toEqual([secondPointer]);

    // The next expired candidate loses its reservation before the newer one publishes.
    const preempted = updateWire(first.revision + 3, "reservation wins");
    const newer = updateWire(first.revision + 4, "newer canonical winner");
    deferPublication = true;
    await noReceipt(preempted, 503);
    await expireHead();
    await noReceipt(newer, 503);
    const stagedCount = stage.mock.calls.length;
    deferPublication = false;
    await noReceipt(preempted, 503);
    expect(await pointers()).toEqual([secondPointer]);
    await receipt(newer);
    await readTurns("newer canonical winner", vector.batch.records[1]!.payload.content);
    const latestPointer = (await pointers())[0]!;
    expect(latestPointer.revision).toBe(3);
    await noReceipt(collected, 409);
    await noReceipt(preempted, 409);
    expect(stage).toHaveBeenCalledTimes(stagedCount);
    expect(await pointers()).toEqual([latestPointer]);
    expect((await snapshot()).rows.find(({ row }) => row.turn_index === first.payload.turn_index)?.row.content)
      .toBe("newer canonical winner");

    revokeAfterLanding = true;
    const refused = await update(first.revision + 5, "revoked before publication");
    await expect(ingest()(tenant, refused)).rejects.toMatchObject({ code: "42501", message: "direct turns: upload consent required" });
    expect(await pointers()).toEqual([latestPointer]);

    await setConsent("all");
    const [latestBatch, , latestToken] = stage.mock.calls.at(-2)!;
    await db.query("UPDATE sessions.session_index SET manifest_etag=$1 WHERE manifest_key=$2",
      ["another-etag", latestPointer.manifest_key]);
    await expect(publish(latestBatch, latestToken, signal)).rejects.toMatchObject({
      code: "40001", message: "direct turns: published pointer differs",
    });
    await db.query("UPDATE sessions.session_index SET manifest_etag=$1 WHERE manifest_key=$2",
      [latestPointer.manifest_etag, latestPointer.manifest_key]);
    const realRuntime = updateWire(first.revision + 6, "published by hosted composition");
    await expireHead();
    await receipt(realRuntime, runtime.accept);
    await readTurns("published by hosted composition", vector.batch.records[1]!.payload.content);
    const currentPointer = (await pointers())[0]!;
    const beforeErase = store.versions(currentPointer.manifest_key);
    expect(beforeErase).toHaveLength(1);
    const secondWriter = { ...tenant, userId: "fixture-other-writer" };
    await consent.apply(secondWriter, { mode: "all", confirmOrigins: [TURN_ORIGIN_ID] },
      { trusted: true, nowMs: receivedAt.getTime() });
    const competing = updateWire(first.revision + 7, "erased during S3 write");
    const record = competing.batch.records[0]!;
    record.payload.session_owner = secondWriter.userId;
    record.payload.turn_index = 2;
    record.record_id = turnRecordId(tenant.workspaceId, scope.source, scope.sessionId, 2);
    const importFence = () => inRole("service_role", "SELECT sessions.ingest_turn_fences_import($1::jsonb)", [JSON.stringify([{
      org_id: tenant.orgId, workspace_id: tenant.workspaceId, source: scope.source, session_id: scope.sessionId,
    }])]);
    const erasedInFlight = await send(competing, acceptDirectTurns(s3Ledger(store, origin.keyRoot), {
      ...publication,
      async stage(batch, records, token) {
        await stageImages(batch, records, token);
        await importFence();
        // SQL fenced both writers before their registry rows were removed.
        expect((await db.query("SELECT user_id FROM sessions.turn_writers")).rows).toEqual([]);
        expect((await db.query("SELECT user_id FROM sessions.ingest_direct_turn_fanout ORDER BY user_id")).rows)
          .toEqual([secondWriter, tenant].map(({ userId }) => ({ user_id: userId })));
        await db.exec("UPDATE sessions.ingest_direct_turn_fanout SET queued_at=clock_timestamp()-interval '120 seconds'");
        expect(await handoffAge()).toBeGreaterThanOrEqual(120);
        const otherTarget = { ...target, origin: wrongOrigin };
        expect(await handoffAge(wrongOrigin.sha256)).toBe(0);
        expect(await drainDirectTurnFences(run, store, otherTarget, signal, 10)).toBe(0);
        expect((await db.query("SELECT count(*)::int AS pending FROM sessions.ingest_direct_turn_fanout")).rows)
          .toEqual([{ pending: 2 }]);
        const noListBucket = new Proxy(store, { get(target, property) {
          if (property === "getObject") return async (key: Parameters<ObjectStore["getObject"]>[0]) => {
            try {
              return await target.getObject(key);
            } catch (error) {
              if (isObjectStoreError(error, "not_found")) throw new ObjectStoreError("unauthorized", "s3", "fixture 403", { status: 403 });
              throw error;
            }
          };
          const method = Reflect.get(target, property);
          return typeof method === "function" ? method.bind(target) : method;
        } });
        const rearm = (writer: typeof tenant) => s3LedgerKeys(origin.keyRoot, writer).rearm(TURN_ORIGIN_ID, scope.source, scope.sessionId);
        const deniedRearm = rearm(secondWriter);
        const healthyRearm = rearm(tenant);
        const rearmAttempts: string[] = [];
        let denyRearm = true;
        const partiallyDenied = new Proxy(noListBucket, { get(target, property) {
          if (property === "put") return async (...args: Parameters<ObjectStore["put"]>) => {
            if (args[0] === deniedRearm || args[0] === healthyRearm) rearmAttempts.push(args[0]);
            if (denyRearm && args[0] === deniedRearm) throw new ObjectStoreError("unauthorized", "s3", "fixture 403", { status: 403 });
            return target.put(...args);
          };
          return Reflect.get(target, property);
        } });
        await db.query("UPDATE sessions.ingest_direct_turn_fanout SET queued_at=queued_at-interval '1 second' WHERE user_id=$1",
          [secondWriter.userId]);
        const checkpoint = () => db.query("SELECT completed_at::text FROM sessions.ingest_direct_turn_fanout_checkpoint ORDER BY origin_sha256");
        const readyBeforeDenial = (await checkpoint()).rows;
        await expect(drainDirectTurnFences(run, partiallyDenied, target, signal, 10)).rejects.toThrow("direct_turn_fanout_unavailable");
        expect(rearmAttempts).toEqual([deniedRearm, healthyRearm]);
        expect(await store.head(objectKey(healthyRearm))).toBeDefined();
        expect((await db.query("SELECT user_id,lease_until>clock_timestamp() AS leased FROM sessions.ingest_direct_turn_fanout")).rows)
          .toEqual([{ user_id: secondWriter.userId, leased: true }]);
        expect((await checkpoint()).rows).toEqual(readyBeforeDenial);
        await db.exec(`UPDATE sessions.ingest_direct_turn_fanout
          SET lease_until=now()-interval '2 seconds',retry_at=now()-interval '1 second'`);
        denyRearm = false;
        expect(await drainDirectTurnFences(run, partiallyDenied, target, signal, 10)).toBe(1);
        expect(rearmAttempts).toEqual([deniedRearm, healthyRearm, deniedRearm]);
      },
    }), secondWriter);
    expect(erasedInFlight.status).toBe(409);
    expect(erasedInFlight.headers.has(TURN_FENCE_HEADER)).toBe(false);
    expect(await erasedInFlight.json()).toMatchObject({ error: { code: "operator_session_erased" } });
    expect(await drainDirectTurnFences(run, store, target, signal, 10)).toBe(0);
    expect(await handoffAge()).toBe(0);
    expect(store.versions(currentPointer.manifest_key)).toEqual(beforeErase);
    await db.query(`UPDATE sessions.upload_deletions SET deleted_at=now()-interval '6 minutes'
      WHERE (org_id,workspace_id,source,session_id)=($1,$2,$3,$4)`,
      [tenant.orgId, tenant.workspaceId, scope.source, scope.sessionId]);
    // Simulate the earlier collector's five-minute leases expiring during the stall.
    await db.exec(`UPDATE sessions.ingest_publication_objects SET lease_until=now()-interval '1 second'
      WHERE lease_token IS NOT NULL`);
    expect(await managedPurgeAge()).toBeGreaterThanOrEqual(360);
    expect(await managedPurgeAge(wrongOrigin.sha256)).toBe(0);
    for (const writer of [tenant, secondWriter]) {
      const ledgerKeys = s3LedgerKeys(origin.keyRoot, writer);
      const fence = await s3LedgerObjects(store, origin.keyRoot).readFence(ledgerKeys.fence);
      expect(fence.state === "present" && isDeleted(fence.fence, TURN_ORIGIN_ID, scope.source, scope.sessionId)).toBe(true);
      expect(await store.head(objectKey(ledgerKeys.owner(TURN_ORIGIN_ID, scope.source, scope.sessionId)))).toBeDefined();
      expect(await store.head(objectKey(ledgerKeys.rearm(TURN_ORIGIN_ID, scope.source, scope.sessionId)))).toBeDefined();
    }
    const [revokedBatch, , revokedToken] = stage.mock.calls.at(-1)!;
    await expect(publish(revokedBatch, revokedToken, signal)).rejects.toMatchObject({ code: "40001" });
    expect((await pointers()).filter((pointer) => pointer.deleted_at === null)).toEqual([]);
    const erased = await get();
    expect(erased.status).toBe(200);
    expect(await erased.json()).toMatchObject({ sessionId: scope.sessionId, turns: [] });
    for (const [wire, writer] of [[realRuntime, tenant], [competing, secondWriter]] as const) {
      const blocked = await send(wire, runtime.accept, writer);
      expect(blocked.status).toBe(409);
      expect(blocked.headers.has(TURN_FENCE_HEADER)).toBe(false);
      expect(await blocked.json()).toMatchObject({ error: { code: "operator_session_erased" } });
    }
    const gc = publicationGcLedger({ query: run, queryBounded: run } as unknown as SemanticBoundedSql, target);
    const retired = await gc.claim(100, signal);
    expect(retired).toEqual(expect.arrayContaining([expect.objectContaining({ key: currentPointer.manifest_key })]));
    const currentTicket = retired.find((ticket) => ticket.key === currentPointer.manifest_key)!;
    await expect(collectPublicationObject(currentTicket, { ledger: gc, target, store, eraser: {
      async eraseObjectExcept() { throw new Error("fixture purge denied"); },
    } }, signal)).rejects.toThrow("fixture purge denied");
    expect(await handoffAge()).toBe(0);
    expect(await managedPurgeAge()).toBeGreaterThanOrEqual(360);
    expect(store.versions(currentPointer.manifest_key).map((version) => version.id)).toContain(beforeErase[0]!.id);
    for (const ticket of retired) {
      expect(await collectPublicationObject(ticket, { ledger: gc, target, store, eraser: store.eraser() }, signal)).toBe(true);
    }
    const remaining = store.versions(currentPointer.manifest_key);
    expect(remaining).toHaveLength(1);
    expect(remaining[0]!.id).not.toBe(beforeErase[0]!.id);
    expect(JSON.parse(new TextDecoder().decode(remaining[0]!.body!))).toMatchObject({ kind: "upload-generation-redaction" });
    expect(await gc.claim(100, signal)).toEqual([]);
    expect(await managedPurgeAge()).toBe(0);

    const resetSession = "fixture-reset-session";
    const resetWire = updateWire(first.revision + 8, "published before a user reset");
    const beforeReset = resetWire.batch.records[0]!;
    beforeReset.session_id = resetSession;
    beforeReset.payload.session_id = resetSession;
    beforeReset.record_id = turnRecordId(tenant.workspaceId, scope.source, resetSession, beforeReset.payload.turn_index);
    await receipt(resetWire, runtime.accept);
    const beforeResetRead = await get(resetSession);
    expect(beforeResetRead.status).toBe(200);
    expect(await beforeResetRead.json()).toMatchObject({ turns: [{ content: "published before a user reset" }] });
    await s3ControlMirror(store, origin.keyRoot).resetUploadedSessions(tenant, "fixture-reset");
    await sqlLedger(run).resetUploadedSessions(tenant, "fixture-reset");
    const replayAfterReset = await send(resetWire, runtime.accept);
    expect(replayAfterReset.status).toBe(503);
    expect(replayAfterReset.headers.has(TURN_FENCE_HEADER)).toBe(false);
    const afterReset = await get(resetSession);
    expect(afterReset.status).toBe(200);
    expect(await afterReset.json()).toMatchObject({ sessionId: resetSession, turns: [] });
  } finally {
    await fixture.close();
  }
}, 30_000);
