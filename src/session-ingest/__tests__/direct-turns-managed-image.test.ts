import { expect, test } from "bun:test";
import { zstdDecompressSync } from "node:zlib";
import { objectKey, uploadGenerationPrefix } from "../../../packages/object-store/src/index.ts";
import { normalizeEtag } from "../../../packages/pipeline/src/lib/pipeline/adapter.ts";
import { canonicalSnapshot, type CanonicalPointer } from "../../session-read-api/canonical.ts";
import { directTurnCandidateWriter, writeDirectTurnsImage } from "../direct-turns-candidate.ts";
import { prepareDirectTurnsImage, preparePublicationImage, writePublicationImage } from "../publication-image.ts";
import { s3PublicationOrigin } from "../publication-origin.ts";
import type { PublicationHead, PublicationRpc, PublicationTarget, PublicationTicket } from "../publication-protocol.ts";
import { parseReceiptSeatSnapshot } from "../publication-seats.ts";
import { parseTurnBatch, TURN_ORIGIN_ID } from "../turns.ts";
import { prepareDelivery } from "../vendor/delivery/prepare.ts";
import { liveLine, liveMachineId } from "../writer.ts";
import vector from "./fixtures/relayhistory-turn-batch.json";
import { scratchStore } from "./support.ts";

const tenant = { orgId: "org-a", workspaceId: "ws-a", userId: "user-a" };
const scope = { orgId: tenant.orgId, workspaceId: tenant.workspaceId, source: "claude", sessionId: "sess-fixture" };
const receivedAt = new Date("2026-11-07T10:00:00.000Z");
const origin = s3PublicationOrigin({ provider: "s3", bucket: "fixture-bucket", region: "us-east-1", keyRoot: "fixture-root" });
const target: PublicationTarget = { bucket: origin.bucket, region: origin.region, keyRoot: origin.keyRoot,
  provider: origin.provider, origin, generation: "a".repeat(64) };
const prefix = (generation: string) => uploadGenerationPrefix(`${origin.keyRoot}/${tenant.orgId}`, generation);
const machineId = liveMachineId(tenant.workspaceId, TURN_ORIGIN_ID, tenant.userId);

test("a G6 update keeps the prior buffered image readable while its complete managed candidate is staged", async () => {
  const scratch = scratchStore();
  try {
    const store = scratch.store;
    const signal = new AbortController().signal;
    const priorGeneration = crypto.randomUUID();
    const newGeneration = crypto.randomUUID();
    const started = receivedAt.toISOString();
    const prepared = await prepareDelivery(tenant, parseTurnBatch(vector, tenant));
    const stage = { key: "unused", sha256: "b".repeat(64), bytes: 1, groupOrdinals: [[0, 1]] };
    const records = prepared.records.map((record, ord) => ({
      ord, source: record.source, session_id: record.session_id, record_id: record.record_id,
      revision_id: record.revision_id, revision: record.revision, digest: record.digest,
    }));
    const priorHead: PublicationHead = {
      groupIndex: 0, ordinals: [0, 1], generation: priorGeneration, prefix: prefix(priorGeneration), headVersion: "1",
      revision: "1", previousKey: null, previousRawSha256: null, basePointer: null,
      source: scope.source, sessionId: scope.sessionId, physicalWorkspace: tenant.workspaceId, physicalSource: scope.source,
      physicalSession: scope.sessionId, machineId, fenceEpoch: "0", resetEpoch: "0",
    };
    const receiptSeats = parseReceiptSeatSnapshot({
      controlEpoch: "c".repeat(64), sourceIdentitySha256: "d".repeat(64), allocatedHighWater: "0", lastAssignedSeat: "2",
      records: records.map((record) => ({
        ord: record.ord, seat: String(record.ord + 1), bodyAccepted: true,
        candidateDigest: record.digest, firstDigest: record.digest, fenceEpoch: "0", resetEpoch: "0",
      })),
    }, records, stage);
    const ticket: PublicationTicket = {
      schemaGeneration: target.generation, attemptToken: crypto.randomUUID(), leaseToken: crypto.randomUUID(),
      leaseUntil: started, stageToken: crypto.randomUUID(), stageVersion: "1", outboxVersion: "1",
      tenant, originId: TURN_ORIGIN_ID, batchId: prepared.batchId, batchDigest: prepared.batchDigest,
      claimToken: crypto.randomUUID(), stage, records, receiptSeats, acceptedOrdinals: [0, 1], heads: [priorHead],
    };
    const prior = await preparePublicationImage(ticket, priorHead, {
      header: { v: 1, publication_state: "buffered", claim_token: ticket.claimToken, batch_digest: ticket.batchDigest,
        received_at: started, org_id: tenant.orgId, workspace_id: tenant.workspaceId, origin_id: TURN_ORIGIN_ID,
        user_id: tenant.userId, groups: [[scope.source, scope.sessionId]] },
      groups: [{ source: scope.source, sessionId: scope.sessionId, lines: prepared.records.map((record) => liveLine(record, started)) }],
      spec: stage,
    }, target, store, signal, () => receivedAt);
    await writePublicationImage(ticket, prior, { async prepare() {}, async register() {} } as PublicationRpc, store, signal, target);
    const etag = normalizeEtag((await store.head(objectKey(prior.spec.manifestKey)))?.version.eTag);
    expect(etag).toBeTruthy();
    const published = { ...prior.spec.pointerRow, manifest_etag: etag } as unknown as CanonicalPointer;
    const first = vector.batch.records[0]!;
    const updateVector = {
      ...vector, batch: { ...vector.batch, batch_id: "fixture-update", records: [{
        ...first, revision: first.revision + 1, revision_id: "turnrev:fixture-update",
        payload: { ...first.payload, content: "updated by G6" },
      }] },
    };
    const update = await prepareDelivery(tenant, parseTurnBatch(updateVector, tenant));
    const batch = {
      tenant, batchDigest: update.batchDigest, claimToken: crypto.randomUUID(), records: update.records, receivedAt,
      managedBase: { generation: priorGeneration, originSha256: origin.sha256 },
    };
    const head = { ...priorHead, generation: newGeneration, prefix: prefix(newGeneration), revision: "2", basePointer: { ...published } };
    await expect(prepareDirectTurnsImage({ ...batch, managedBase: { ...batch.managedBase, originSha256: "e".repeat(64) } },
      head, target, store, signal)).rejects.toMatchObject({ code: "publication_direct_scope_mismatch" });
    await expect(prepareDirectTurnsImage(batch, { ...head, basePointer: { ...published, manifest_etag: "stale" } },
      target, store, signal)).rejects.toMatchObject({ code: "publication_previous_snapshot_mismatch" });
    const candidate = await prepareDirectTurnsImage(batch, head, target, store, signal);
    expect((await store.list(objectKey(prefix(newGeneration)))).items).toEqual([]);
    expect(candidate.baseCopies.map(({ sourceKey }) => sourceKey)).toEqual([prior.newChunk.spec.key]);
    expect(candidate.manifest.session).toEqual(prior.manifest.session);
    expect(candidate.manifest.revision).toBe(2);

    let pointer = published;
    const read = async () => {
      const snapshot = await canonicalSnapshot({
        pointers: async () => [pointer], store, provider: "s3", bucket: target.bucket,
        prefix: { PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: target.keyRoot },
        decompress: (bytes) => new Uint8Array(zstdDecompressSync(bytes)),
      }, scope);
      return snapshot.rows.filter(({ table }) => table === "conversation_turns")
        .map(({ row }) => ({ index: row.turn_index, content: row.content }))
        .sort((a, b) => Number(a.index) - Number(b.index));
    };
    const priorTurns = vector.batch.records.map(({ payload }) => ({ index: payload.turn_index, content: payload.content }));
    expect(await read()).toEqual(priorTurns);
    const registered: string[] = [];
    let landed: unknown = null;
    const write = directTurnCandidateWriter(async (_sql, args) => {
      expect(args.slice(1)).toEqual([origin.provider, origin.sha256]);
      const intent = JSON.parse(String(args[0])) as { objects: { key: string }[]; landed: unknown };
      if (intent.landed !== null) {
        const metadata = await store.head(objectKey(candidate.spec.manifestKey));
        expect(normalizeEtag(metadata?.version.eTag)).toEqual((intent.landed as CanonicalPointer).manifest_etag);
        expect(intent.objects.map(({ key }) => key)).toEqual([candidate.spec.manifestKey]);
        landed = intent.landed;
      } else registered.push(...intent.objects.map(({ key }) => key));
      return { rows: [{ result: { registered: true, leaseUntil: new Date(Date.now() + 60000).toISOString() } }] };
    }, target, store);
    const spec = { candidateGeneration: newGeneration, tenant, batchDigest: update.batchDigest,
      claimToken: batch.claimToken, source: scope.source, sessionId: scope.sessionId,
      baseHeadVersion: head.headVersion, baseManifestEtag: etag ?? null };
    await expect(writeDirectTurnsImage(write, { ...spec, claimToken: crypto.randomUUID() }, candidate, signal))
      .rejects.toMatchObject({ code: "direct_turn_candidate_unavailable" });
    const next = await writeDirectTurnsImage(write, spec, candidate, signal) as unknown as CanonicalPointer;
    expect(registered).toEqual([candidate.baseCopies[0]!.spec.key, candidate.newChunk.spec.key, candidate.spec.manifestKey]);
    expect(landed).toEqual(next);
    expect(next.machine_id).toBe(published.machine_id);
    expect(next.manifest_key).toStartWith(prefix(newGeneration));
    expect(await read()).toEqual(priorTurns);
    pointer = next; // Simulate the SQL pointer flip after the candidate PUTs finish.
    expect(await read()).toEqual([{ index: first.payload.turn_index, content: "updated by G6" }, priorTurns[1]]);
  } finally {
    scratch.done();
  }
}, 15000);
