import { afterEach, expect, mock, test } from "bun:test";
import { createReadApi } from "../../session-read-api/app.ts";
import { canonicalLiveTurns } from "../../session-read-api/canonical-turns.ts";
import { LEGACY_SOURCE_TABLES } from "../../session-read-api/canonical-legacy.ts";
import type { CanonicalRows } from "../../session-read-api/session-timing-source.ts";
import { objectKey, ObjectStoreError } from "../../shared/vendor.ts";
import {
  encodeIdentity,
  IDENTITY_HEADER,
  SIGNATURE_HEADER,
  signRequest,
  signedBindingIdentity,
  TURN_FENCE_CAPABILITY_PATH,
  TURN_FENCE_HEADER,
  TURN_FENCE_REGISTERED,
} from "../app.ts";
import { acceptDirectTurns, type DirectTurnPublication } from "../direct-turns-commit.ts";
import { receiveDirectTurns, type DirectTurnsAcceptance, type DirectTurnsRuntime } from "../direct-turns.ts";
import { fenceAuthorityKey, fenceAuthorityStopKey, orgFenceAuthorityKey, s3Ledger, type MarkerReader } from "../ledger-s3.ts";
import { sqlTurnFence, type SqlRun } from "../ledger-sql.ts";
import { directTurnRevisionProof, parseTurnBatch, turnRecordId, TURN_ORIGIN_ID } from "../turns.ts";
import { MemoryConsentStore } from "../upload-consent.ts";
import { liveLine } from "../writer.ts";
import { MAX_DELIVERY_BYTES } from "../vendor/delivery/delivery-contracts.ts";
import { prepareDelivery } from "../vendor/delivery/prepare.ts";
import { scratchStore } from "./support.ts";
import fixture from "./fixtures/relayhistory-turn-batch.json";
import vectors from "./fixtures/relayhistory-direct-turns.vectors.json";

const batchBody = new TextEncoder().encode(JSON.stringify(fixture));
const identify = signedBindingIdentity(vectors.testOnlySigningKey, () => vectors.signedAtSeconds);

function request(vector: { method: string; path: string; signature: string }, body?: Uint8Array<ArrayBuffer>) {
  return new Request(new URL(vector.path, "https://turns-direct.internal"), {
    method: vector.method,
    headers: {
      [IDENTITY_HEADER]: vectors.identityHeader,
      [SIGNATURE_HEADER]: vector.signature,
      ...(body ? { "content-type": "application/json" } : {}),
    },
    body,
  });
}

test("the shared sender vectors authenticate the exact capability and batch requests", async () => {
  expect(vectors.capability.path).toBe(TURN_FENCE_CAPABILITY_PATH);
  expect(vectors.capability.headers[TURN_FENCE_HEADER]).toBe(TURN_FENCE_REGISTERED);
  expect(encodeIdentity(vectors.identity)).toBe(vectors.identityHeader);
  expect(identify(request(vectors.capability), new Uint8Array())).toEqual(vectors.identity);
  const identity = identify(request(vectors.write, batchBody), batchBody);
  expect(identity).toEqual(vectors.identity);
  const prepared = await prepareDelivery(identity, parseTurnBatch(fixture, identity));
  expect(prepared.receipt).toEqual(vectors.write.receipt);
});

test("the signed batch cannot be moved to another tenant, route, or body", () => {
  const changedTenant = request(vectors.write, batchBody);
  changedTenant.headers.set(IDENTITY_HEADER, encodeIdentity({ ...vectors.identity, workspaceId: "ws-other" }));
  expect(() => identify(changedTenant, batchBody)).toThrow();
  expect(() => identify(request({ ...vectors.write, path: "/v1/delivery/batches" }, batchBody), batchBody)).toThrow();
  const changedBytes = new TextEncoder().encode(JSON.stringify(fixture, null, 2));
  expect(() => identify(request(vectors.write, changedBytes), changedBytes)).toThrow();
});

const KEY_ROOT = "fixture-root";
const marker = {
  v: 1, fenceBackfill: "complete", revisionBackfill: "complete", ownershipBackfill: "complete",
  controlMirror: "on", rearmSweeper: "live", revisionLayout: "4096", workerHttpAdmission: "off", writtenAtMs: 1,
};
const orgMarker = orgFenceAuthorityKey(KEY_ROOT, vectors.identity.orgId);
const nowMs = vectors.signedAtSeconds * 1000;
const { scopes: _scopes, ...tenant } = vectors.identity;
const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach(close => close()));

function receiver(options: {
  accept?: DirectTurnsRuntime["accept"];
  withConsent?: boolean;
  fenced?: [string, string][];
  getTargetObject?: MarkerReader["getObject"];
} = {}) {
  const { store, done } = scratchStore();
  cleanups.push(done);
  const acceptBatch = mock<DirectTurnsRuntime["accept"]>(options.accept ?? (async () => "visible"));
  const assertReady = mock<DirectTurnsRuntime["assertReady"]>(async () => {});
  const consent = new MemoryConsentStore();
  const configured = options.withConsent === false
    ? Promise.resolve()
    : consent.apply(tenant, { mode: "all", confirmOrigins: [TURN_ORIGIN_ID] }, { trusted: true, nowMs });
  const run = mock<SqlRun>(async (query, params) => {
    if (query.includes("ingest_turn_capability")) return { rows: [{ result: { turnFence: "registered-v1" } }] };
    expect(query).toContain("ingest_turn_register");
    expect(JSON.parse(String(params[0]))).toEqual({ tenant, sessions: [["claude", "sess-fixture"]] });
    return { rows: [{ result: { fenced: options.fenced ?? [] } }] };
  });
  const runtime = mock(async (): Promise<DirectTurnsRuntime> => {
    await configured;
    return {
      signingKey: vectors.testOnlySigningKey,
      deliver: { target: { store: options.getTargetObject ? { ...store, getObject: options.getTargetObject } : store, keyRoot: KEY_ROOT } },
      turnFence: sqlTurnFence(run),
      uploadConsent: { store: consent, nowMs: () => nowMs },
      assertReady,
      accept: acceptBatch,
      nowMs: () => nowMs,
    };
  });
  return {
    acceptBatch, assertReady, consent, run, runtime,
    put: (key: string, doc: unknown) => store.put(objectKey(key), new TextEncoder().encode(JSON.stringify(doc))),
    read: (flag = "true") => receiveDirectTurns(request(vectors.capability), flag, runtime),
    write: (req = request(vectors.write, batchBody)) => receiveDirectTurns(req, "true", runtime),
  };
}

test("the private receiver stays off for other flag values and routes", async () => {
  const h = receiver();
  expect((await receiveDirectTurns(request(vectors.capability), undefined, h.runtime)).status).toBe(503);
  for (const flag of ["", "off", "TRUE", " true", "1"]) {
    expect((await h.read(flag)).status).toBe(503);
  }
  expect((await receiveDirectTurns(request({ ...vectors.write, path: "/v1/delivery/batches" }, batchBody), "true", h.runtime)).status).toBe(404);
  expect(h.runtime).not.toHaveBeenCalled();
});

test("the private receiver requires this org's current marker and honors the stop", async () => {
  const h = receiver();
  await h.put(fenceAuthorityKey(KEY_ROOT), marker);
  const missing = await h.read();
  expect(missing.status).toBe(503);
  expect((await missing.json() as { error: { code: string } }).error.code).toBe("ledger_fence_authority_missing");
  await h.put(orgMarker, { ...marker, orgId: "other-org" });
  const mismatch = await h.write();
  expect(mismatch.status).toBe(503);
  expect((await mismatch.json() as { error: { code: string } }).error.code).toBe("ledger_fence_authority_org_mismatch");
  expect(h.assertReady).not.toHaveBeenCalled();
  expect(h.acceptBatch).not.toHaveBeenCalled();
  await h.put(orgMarker, { ...marker, orgId: vectors.identity.orgId });
  expect((await h.read()).status).toBe(204);
  await h.put(fenceAuthorityStopKey(KEY_ROOT), { v: 1 });
  const stopped = await h.read();
  expect(stopped.status).toBe(503);
  expect((await stopped.json() as { error: { code: string } }).error.code).toBe("ledger_fence_authority_stopped");
});

test("a denied marker read through the Locker target refuses the write and capability", async () => {
  const getObject = mock<MarkerReader["getObject"]>(async (key) => {
    if (String(key) === fenceAuthorityStopKey(KEY_ROOT))
      throw new ObjectStoreError("not_found", "fixture", "stop is absent", { status: 404 });
    expect(String(key)).toBe(orgMarker);
    throw new ObjectStoreError("unauthorized", "fixture", "private provider diagnostic", { status: 403 });
  });
  const h = receiver({ getTargetObject: getObject });
  for (const result of [await h.read(), await h.write()]) {
    expect(result.status).toBe(503);
    expect(result.headers.has(TURN_FENCE_HEADER)).toBe(false);
    expect((await result.json() as { error: { code: string } }).error.code).toBe("delivery_unavailable");
  }
  expect(getObject).toHaveBeenCalledTimes(4);
  expect(h.run).not.toHaveBeenCalled();
  expect(h.acceptBatch).not.toHaveBeenCalled();
});

test("a stop written to the Locker during publication suppresses the final receipt", async () => {
  const entered = Promise.withResolvers<void>();
  const complete = Promise.withResolvers<void>();
  const h = receiver({ async accept() {
    entered.resolve();
    await complete.promise;
    return "visible";
  } });
  await h.put(orgMarker, { ...marker, orgId: tenant.orgId });
  const writing = h.write();
  try {
    await Promise.race([entered.promise, writing.then(() => { throw new Error("write ended before publication"); })]);
    await h.put(fenceAuthorityStopKey(KEY_ROOT), { v: 1 });
  } finally {
    complete.resolve();
  }
  const result = await writing;
  expect(result.status).toBe(503);
  expect(result.headers.has(TURN_FENCE_HEADER)).toBe(false);
  expect(result.headers.has("x-relay-turn-storage")).toBe(false);
  expect(await result.json()).toMatchObject({ error: { code: "ledger_fence_authority_stopped" } });
});

test("a pending publication remains retryable and its recovered revision reuses the final receipt", async () => {
  let outcome: DirectTurnsAcceptance = "pending";
  const h = receiver({ async accept() {
    return outcome;
  } });
  await h.put(orgMarker, { ...marker, orgId: vectors.identity.orgId });
  const capability = await h.read();
  expect(capability.status).toBe(vectors.capability.status);
  for (const [name, value] of Object.entries(vectors.capability.headers)) expect(capability.headers.get(name)).toBe(value);
  const pending = await h.write();
  expect(pending.status).toBe(503);
  expect(pending.headers.has("x-relay-turn-storage")).toBe(false);

  outcome = "visible";
  for (let i = 0; i < 2; i++) {
    const response = await h.write();
    expect(response.status).toBe(200);
    expect(response.headers.has("x-relay-admission")).toBe(false);
    for (const [name, value] of Object.entries(vectors.capability.headers)) expect(response.headers.get(name)).toBe(value);
    expect(await response.json()).toEqual(vectors.write.receipt);
  }
  expect(h.acceptBatch).toHaveBeenCalledWith(tenant, expect.objectContaining({ receipt: vectors.write.receipt }));
});

test("the signed receiver accepts the sender's full record budget plus envelope overhead", async () => {
  const h = receiver();
  await h.put(orgMarker, { ...marker, orgId: tenant.orgId });

  const senderRecordBytes = 1_400_000;
  const template = fixture.batch.records[0]!;
  const makeRecord = (turnIndex: number) => {
    const recordId = turnRecordId(tenant.workspaceId, template.source, template.session_id, turnIndex);
    const revision = template.revision + turnIndex;
    return {
      ...template,
      record_id: recordId,
      revision_id: `turnrev:${recordId.slice(5, 37)}:${revision}`,
      revision,
      payload: {
        ...template.payload,
        id: `00000000-aaaa-4bbb-8ccc-${String(turnIndex).padStart(12, "0")}`,
        turn_index: turnIndex,
        content: "é".repeat(1_000),
      },
    };
  };
  const records = Array.from({ length: 500 }, (_, index) => makeRecord(index));
  const recordBytes = () => records.reduce((sum, record) => sum + Buffer.byteLength(JSON.stringify(record), "utf8"), 0);
  const remaining = senderRecordBytes - recordBytes();
  expect(remaining).toBeGreaterThan(0);
  records[0]!.payload.content += "é".repeat(Math.floor(remaining / 2)) + "a".repeat(remaining % 2);
  expect(recordBytes()).toBe(senderRecordBytes);

  const encode = (batchRecords: typeof records) => new TextEncoder().encode(JSON.stringify({
    ...fixture, batch: { ...fixture.batch, records: batchRecords },
  }));
  const sign = (body: Uint8Array<ArrayBuffer>) => request({
    ...vectors.write,
    signature: signRequest(vectors.testOnlySigningKey, vectors.signedAtSeconds,
      vectors.write.method, vectors.write.path, vectors.identityHeader, body),
  }, body);
  const body = encode(records);
  expect(body.byteLength).toBeGreaterThan(senderRecordBytes);
  expect(body.byteLength).toBeLessThan(MAX_DELIVERY_BYTES);
  const accepted = await h.write(sign(body));
  expect(accepted.status).toBe(200);
  expect(accepted.headers.has("x-relay-admission")).toBe(false);
  for (const [name, value] of Object.entries(vectors.capability.headers)) expect(accepted.headers.get(name)).toBe(value);
  expect(await accepted.json()).toEqual({
    protocolVersion: 1, acceptanceLevel: "durable", receiptId: expect.any(String),
    batchId: fixture.batch.batch_id, acceptedRevisionIds: records.map(record => record.revision_id),
    unsupportedRevisionIds: [],
  });

  const tooMany = await h.write(sign(encode(Array.from({ length: 501 }, (_, index) => makeRecord(index)))));
  expect(tooMany.status).toBe(400);
  const tooLarge = new Uint8Array(MAX_DELIVERY_BYTES + 1).fill(0x20);
  tooLarge.set(body);
  expect((await h.write(sign(tooLarge))).status).toBe(413);
  expect(h.acceptBatch).toHaveBeenCalledTimes(1);
}, 15_000);

test("a newer published winner terminates the superseded request without an older receipt", async () => {
  const h = receiver({ accept: async () => "superseded" });
  await h.put(orgMarker, { ...marker, orgId: vectors.identity.orgId });
  const response = await h.write();
  expect(response.status).toBe(409);
  expect(response.headers.has("x-relay-turn-storage")).toBe(false);
  expect(response.headers.has(TURN_FENCE_HEADER)).toBe(false);
  expect(await response.json()).toEqual({
    error: { code: "turn_revision_superseded", message: "Direct turns request refused" },
  });
});

test("after publishing B, signed replay of A returns 409 without rewriting the canonical turn", async () => {
  const { store, done } = scratchStore();
  cleanups.push(done);
  const ledger = s3Ledger(store, KEY_ROOT);
  const a = fixture.batch.records[0]!;
  const scope = { ...tenant, source: a.source, sessionId: a.session_id };
  const b = {
    ...a,
    revision: a.revision + 10,
    revision_id: "turnrev:newer-winner",
    payload: { ...a.payload, content: "published by batch B" },
  };
  const batchB = { ...fixture, batch: { ...fixture.batch, batch_id: "turns:fixture-newer", records: [b] } };
  const bodyB = new TextEncoder().encode(JSON.stringify(batchB));
  const requestB = () => request(
    { ...vectors.write, signature: signRequest(vectors.testOnlySigningKey, vectors.signedAtSeconds,
      vectors.write.method, vectors.write.path, vectors.identityHeader, bodyB) },
    bodyB,
  );

  let canonical: CanonicalRows = {
    rows: [],
    legacyCoverage: { version: 1, tables: [...LEGACY_SOURCE_TABLES] },
  };
  const staged = new Map<string, CanonicalRows["rows"]>();
  const stage = mock<DirectTurnPublication["stage"]>(async ({ prepared }, records) => {
    staged.set(prepared.batchId, canonicalLiveTurns(
      records.map((record) => JSON.parse(liveLine(record, new Date(nowMs).toISOString(), directTurnRevisionProof(record)))),
      scope, true,
    ));
  });
  const recover = mock((batchId: string) => {
    const next = staged.get(batchId);
    if (!next) return false;
    const indexes = new Set(next.map(({ row }) => row.turn_index));
    canonical = { ...canonical, rows: [...canonical.rows.filter(({ row }) => !indexes.has(row.turn_index)), ...next] };
    return true;
  });
  const withPublicationBarrier = mock<DirectTurnPublication["withPublicationBarrier"]>(async ({ prepared }, work) => work({
    readCurrent: async () => [canonical],
    recover: async () => recover(prepared.batchId),
  }));
  const h = receiver({ accept: acceptDirectTurns(ledger, { stage, async authorizeCommit() {}, withPublicationBarrier }) });
  await h.put(orgMarker, { ...marker, orgId: tenant.orgId });
  const first = await h.write();
  expect(first.status).toBe(200);
  expect(await first.json()).toEqual(vectors.write.receipt);
  const exactReplay = await h.write();
  expect(exactReplay.status).toBe(200);
  expect(await exactReplay.json()).toEqual(vectors.write.receipt);

  const second = await h.write(requestB());
  expect(second.status).toBe(200);
  expect(await second.json()).toMatchObject({ acceptedRevisionIds: [b.revision_id] });
  const old = await h.write();
  expect(old.status).toBe(409);
  expect(old.headers.has("x-relay-turn-storage")).toBe(false);
  expect(old.headers.has(TURN_FENCE_HEADER)).toBe(false);
  expect(await old.json()).toEqual({
    error: { code: "turn_revision_superseded", message: "Direct turns request refused" },
  });
  expect(stage).toHaveBeenCalledTimes(2);
  expect(recover.mock.calls).toEqual([[fixture.batch.batch_id], [batchB.batch.batch_id]]);
  expect(withPublicationBarrier).toHaveBeenCalledTimes(4);

  const read = createReadApi({
    verify: async () => ({ ...tenant, scopes: ["rth:read"] }),
    ch: { database: "fixture", async command() {}, async insert() {}, async select() { throw new Error("unexpected ClickHouse read"); } },
    liveness: {
      async erased() { return new Set(); },
      async livePointerSessions() { return new Set(); },
      async sessionStart() { return { pointers: 0, live: 0, createdAtMs: null }; },
    },
    completeSinceMs: 0,
    directoryWorkspaces: new Set([tenant.workspaceId]),
    turns: {
      harnesses: async () => [{ harness: scope.source, pointers: 1, live: 1 }],
      source: async () => canonical,
    },
  });
  const result = await read.request(`/v1/sessions/${scope.sessionId}/turns?workspace=${tenant.workspaceId}`, {
    headers: { authorization: "Bearer fixture" },
  });
  expect(result.status).toBe(200);
  expect(await result.json()).toMatchObject({ sessionId: scope.sessionId, turns: [
    { turnIndex: a.payload.turn_index, content: b.payload.content },
    { turnIndex: fixture.batch.records[1]!.payload.turn_index, content: fixture.batch.records[1]!.payload.content },
  ] });
}, 15000);

test("a signed malformed body and a signed foreign tenant are refused before acceptance", async () => {
  const h = receiver();
  const sign = (body: Uint8Array<ArrayBuffer>, identity = vectors.identity) => {
    const req = request({ ...vectors.write, signature: signRequest(vectors.testOnlySigningKey, vectors.signedAtSeconds, vectors.write.method, vectors.write.path, encodeIdentity(identity), body) }, body);
    req.headers.set(IDENTITY_HEADER, encodeIdentity(identity));
    return req;
  };
  expect((await h.write(sign(new TextEncoder().encode("{")))).status).toBe(400);
  expect((await h.write(sign(batchBody, { ...vectors.identity, workspaceId: "foreign-workspace" }))).status).toBe(403);
  expect(h.assertReady).not.toHaveBeenCalled();
  expect(h.acceptBatch).not.toHaveBeenCalled();
});

test("no consent and an already-fenced session both refuse before the acceptance callback", async () => {
  const missingConsent = receiver({ withConsent: false });
  const fenced = receiver({ fenced: [["claude", "sess-fixture"]] });
  for (const h of [missingConsent, fenced]) {
    await h.put(orgMarker, { ...marker, orgId: vectors.identity.orgId });
    const answer = await h.write();
    expect(answer.status).toBe(h === missingConsent ? 503 : 409);
    expect(answer.headers.has("x-relay-turn-storage")).toBe(false);
    expect(h.acceptBatch).not.toHaveBeenCalled();
  }
  expect(missingConsent.run).toHaveBeenCalledTimes(1);
  expect(fenced.run).toHaveBeenCalledTimes(2);
});

for (const outcome of ["visible", "superseded"] as const) {
  test(`revocation during admission suppresses a ${outcome} result`, async () => {
    const started = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<void>();
    const h = receiver({ async accept() {
      started.resolve();
      await finish.promise;
      return outcome;
    } });
    await h.put(orgMarker, { ...marker, orgId: vectors.identity.orgId });
    const writing = h.write();
    try {
      await Promise.race([started.promise, writing.then(() => { throw new Error("write ended before admission"); })]);
      await h.consent.apply(tenant, { deny: [{ source: "claude", sessionId: "sess-fixture" }] }, { trusted: false, nowMs });
    } finally {
      finish.resolve();
    }
    const response = await writing;
    expect(response.status).toBe(503);
    expect(response.headers.has("x-relay-turn-storage")).toBe(false);
    expect((await response.json() as { error: { code: string } }).error.code).toBe("upload_consent_required");
  });
}
