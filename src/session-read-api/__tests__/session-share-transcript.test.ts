/**
 * share-transcript (session-share-transcript.ts) over objects the REAL delivery writer stored and the REAL canonical
 * reader: what proves an upload, what refuses it, and what a page may say. Synthetic ids only, no database.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdDecompressSync } from "node:zlib";
import { TURN_ORIGIN_ID } from "../../session-ingest/turns.ts";
import { newFence, s3Ledger, s3LedgerKeys } from "../../session-ingest/ledger-s3.ts";
import { RESET_MARGIN_DEFAULT_MS } from "../../session-ingest/buffered-drain.ts";
import { deliveryAccount, prepareDelivery } from "../../session-ingest/vendor/delivery/prepare.ts";
import { liveMachineId, writeBatchObjects } from "../../session-ingest/writer.ts";
import { batch, record, scratchStore, TENANT } from "../../session-ingest/__tests__/support.ts";
import { LEGACY_EXPORT_ORIGIN_ID } from "../../shared/legacy-export-machine.ts";
import { buildLockerStore } from "../../shared/locker.ts";
import { canonicalManifestIdentity } from "../../shared/manifest-identity.ts";
import { objectKey, type ManifestV1, type ObjectStore } from "../../shared/vendor.ts";
import { canonicalSnapshot, canonicalSourceGeneration, type CanonicalPointer } from "../canonical.ts";
import { serviceCanonicalDeps } from "../service-canonical.ts";
import { poolTenantRunner, READ_POOL_CONNECT_MS, READ_POOL_STATEMENT_MS } from "../liveness.ts";
import { sqlCanonicalPointers } from "../session-timing-source.ts";
import { sqlSessionShareCheck, type ShareCheckVerdict } from "../session-share-check.ts";
import { shareFenced } from "../session-share-fence.ts";
import { marksChildSession, parseVerifiedWorkspaces, plainWords, proveUploads, SHARE_CURSOR_PREFIX, SHARE_RESET_MARGIN_MS, sessionShareTranscript, shareFinalBackstopMs, shareReadSlots, type ShareTranscriptDeps } from "../session-share-transcript.ts";

const cleanups: Array<() => void> = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));
const T = 1_761_955_200_000;
const KEY = { ...TENANT, source: "claude", sessionId: "sess-1", limit: 200 };

function world(over: Partial<ShareTranscriptDeps> & { scopeBytes?: number; verdicts?: ShareCheckVerdict[] } = {}) {
  const fs = scratchStore();
  cleanups.push(fs.done);
  const { scopeBytes, verdicts = [], ...deps } = over;
  const manifests = new Map<string, ManifestV1>();
  let reads = 0;
  const store: ObjectStore = new Proxy(fs.store, { get: (t, k) => {
    const v = Reflect.get(t, k) as unknown;
    if (typeof v !== "function") return v;
    return (...a: unknown[]) => { if (k === "get" || k === "getObject") reads++; return (v as (...x: unknown[]) => unknown).apply(t, a); };
  } });
  /** One delivery through prepareDelivery and the writer. `stored` edits the records after preparation: a writer bug. */
  const put = async (o: { texts?: string[]; origin?: string; user?: string; batchId?: string; payload?: Record<string, unknown>; stored?: (r: any) => any } = {}) => {
    const origin = o.origin ?? "origin-1", userId = o.user ?? TENANT.userId, batchId = o.batchId ?? "batch-1";
    const tenant = { ...TENANT, userId };
    const records = (o.texts ?? ["one"]).map((text, i) => record({ record_id: `${batchId}-${i}`, origin_id: origin, payload: { text, role: "user", ts_ms: T + manifests.size * 1000 + i, ...o.payload } }));
    const p = await prepareDelivery(tenant, await batch(records, { origin_id: origin, batch_id: batchId, account_id: await deliveryAccount(tenant) }));
    const w = await writeBatchObjects({ store: fs.store, keyRoot: "96bulls", sleep: async () => {} },
      { ...tenant, originId: origin, batchDigest: p.batchDigest, records: p.records.map((r) => (o.stored ?? ((x) => x))(r)) });
    for (const m of w.manifests) manifests.set(m.key, m.manifest);
    return w;
  };
  let edit = (p: CanonicalPointer): CanonicalPointer => p;
  let onPointers = async (_n: number) => {}, pointerReads = 0;
  const pointers = async () => {
    await onPointers(++pointerReads);
    return [...manifests].map(([manifest_key, m]) => {
      const id = canonicalManifestIdentity(m);
      return edit({
        org_id: TENANT.orgId, workspace_id: TENANT.workspaceId, harness: m.session.harness, session_id: id.sessionId, machine_id: id.machineId,
        user_id: String((m.extensions as any)["96bulls"].user_id), storage_provider: "fs", bucket: "b", manifest_key, content_sha256: m.raw.content_sha256,
        raw_format: m.raw.format, revision: m.revision, deleted_at: null,
      });
    });
  };
  // As SESSION_POINTERS_SQL: the rows also answer to the session's physical id, and carry the canonical one.
  const forId = async (id: string) => (await pointers()).filter((p) => p.session_id === id || id === "alias-of-sess-1");
  const checks: unknown[] = [];
  const read = sessionShareTranscript({
    verifiedWorkspaces: parseVerifiedWorkspaces(`${TENANT.orgId}/${TENANT.workspaceId}`),
    fenced: async () => ({ withdrawn: false, lastResetAtMs: 0 }),
    check: async (k) => { checks.push(k); return verdicts.shift() ?? "eligible"; },
    generation: async (identity) => canonicalSourceGeneration(await forId(identity.sessionId), identity),
    // As service-canonical.ts wires it.
    source: (identity, proof) => canonicalSnapshot({
      store, provider: "fs", bucket: "b", prefix: { PIPELINE_KEY_PREFIX: "96bulls", PIPELINE_ORG_FROM_PREFIX: "true" },
      decompress: (b, max) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: max })),
      pointers: async () => { const p = await forId(identity.sessionId); proof.pointers(p); return p; }, admitParts: proof.parts,
    }, identity, scopeBytes === undefined ? {} : { scopeBytes }),
    ...deps,
  });
  return {
    put, read, checks, manifests, store: fs.store, reads: () => reads,
    edit: (f: typeof edit) => { edit = f; }, onPointers: (f: typeof onPointers) => { onPointers = f; },
  };
}
const refused = (reason: string) => ({ eligible: false, reason });

describe("what proves an upload", () => {
  test("the owner reads their transcript, oldest first; only the listed event fields leave", async () => {
    const w = world();
    await w.put({ texts: ["one", "two"] });
    const r = await w.read(KEY);
    if (!r.eligible) throw new Error(r.reason);
    expect(r.events.map((e) => e.content)).toEqual(["one", "two"]);
    expect(r.nextCursor).toBeNull();
    expect(r.generation).toMatch(/^[0-9a-f]{64}$/u);
    for (const e of r.events) expect(Object.keys(e).sort()).toEqual(["actorName", "actorRole", "content", "contentKind", "contentTruncated", "eventId", "kind", "toolName", "toolStatus", "ts", "type"]);
    expect(JSON.stringify(r)).not.toMatch(/user-1|srv_|org-a/u);
    // Before the read and after it.
    expect(w.checks).toEqual(Array(2).fill({ ...TENANT, source: "claude", sessionId: "sess-1" }));
  });

  const HUMAN = { kind: "text", role: "user", origin_kind: "human" }, AGENT = { kind: "text", role: "assistant" };
  const kindsOf = async (...payloads: Record<string, unknown>[]) => {
    const w = world();
    for (const [i, payload] of payloads.entries()) await w.put({ batchId: `batch-${i}`, payload });
    const r = await w.read(KEY);
    if (!r.eligible) throw new Error(r.reason);
    return r.events.map((e) => e.contentKind);
  };

  test("an event says whether it is plain words; reasoning, tool calls and messages nobody is known to have typed are not", async () => {
    expect(await kindsOf(HUMAN, AGENT, { ...AGENT, kind: "thinking" }, { ...AGENT, kind: "tool_use" }, {}, { kind: "text" }, { ...AGENT, is_sidechain: true }))
      .toEqual(["text", "text", "other", "other", "other", "other", "other"]);
    const is = (payload: unknown, kind = "session_event") => plainWords({ kind, payload });
    const human = { ...HUMAN, text: "hi" }, agent = { ...AGENT, text: "hi" };
    expect([is(human), is(agent), is({ ...agent, origin_kind: "human" })]).toEqual(["user", "assistant", "assistant"]);
    for (const off of [false, 0, "0", "false", "", null]) expect(is({ ...agent, is_sidechain: off, is_meta: off })).toBe("assistant");
    for (const base of [human, agent])
      for (const over of [{ kind: "tool_result" }, { kind: "TEXT" }, { kind: undefined }, { role: "tool_result" }, { role: "system" }, { role: undefined },
        { text: undefined }, { text: ["hi"] }, { origin_kind: "peer" }, { origin_kind: "task-notification" }, { origin_kind: "new" }, { origin_kind: 1 },
        { control_kind: "command" }, { is_meta: true }, { is_meta: 1 }, { subagent_session_id: "s" },
        // With and without the agent's id: one adapter sets only the flag.
        { is_sidechain: true }, { is_sidechain: 1 }, { is_sidechain: "true" }, { is_sidechain: "yes" }, { is_sidechain: true, agent_id: "a" }])
        expect([over, is({ ...base, ...over })]).toEqual([over, null]);
    for (const origin_kind of [undefined, null, ""]) expect(is({ ...human, origin_kind })).toBeNull();
    for (const kind of ["history", "tool_call", "file_edit", "trajectory"]) expect(is(human, kind)).toBeNull();
    for (const payload of [null, undefined, "text", [human]]) expect(is(payload)).toBeNull();
  });

  test("text a program put in is not plain words, even under a human origin", () => {
    const is = (text: string) => plainWords({ kind: "session_event", payload: { ...HUMAN, text } });
    for (const text of ["This session is being continued from a previous conversation that ran out of context. Summary: x",
      "Another Claude session sent a message:\n[via Agent Relay \u2014 from @a \u00b7 ref 1]\nhi", "Held peer message from a",
      "[Agent Relay native input \u2014 from @a]\nhi", "note\n[via Agent Relay \u2014 from @a to @b \u00b7 message 1]\nhi",
      "<command-name>/x</command-name>", "<local-command-stdout>x</local-command-stdout>", " <system-reminder>x</system-reminder>", "<task-notification>x"])
      expect([text, is(text)]).toEqual([text, null]);
    for (const text of ["Continue the previous conversation", "How does Agent Relay deliver a message?", "<div> is not centred"]) expect(is(text)).toBe("user");
  });

  test("a session without a person's words has none of the assistant's either: it can be a subagent's", async () => {
    // As a Codex child thread is stored: the parent's prompt and the child's answer, with nothing that says so.
    expect(await kindsOf({ kind: "text" }, AGENT)).toEqual(["other", "other"]);
    expect(await kindsOf({ ...HUMAN, origin_kind: "peer" }, AGENT)).toEqual(["other", "other"]);
    expect(await kindsOf(AGENT, HUMAN)).toEqual(["text", "text"]);
    // The same answer on every page.
    const w = world();
    await w.put({ payload: AGENT });
    await w.put({ batchId: "batch-2", payload: HUMAN });
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible) throw new Error(first.reason);
    const second = await w.read({ ...KEY, limit: 1, cursor: first.nextCursor! });
    expect([first, second].map((r) => r.eligible && r.events.map((e) => e.contentKind))).toEqual([["text"], ["text"]]);
  });

  test("a catalog record that names a parent or a subagent kind marks the whole session", async () => {
    const is = (payload: unknown, kind = "session") => marksChildSession({ kind, payload });
    const facts = (v: unknown) => ({ lifecycle_json: JSON.stringify(v) });
    for (const payload of [{ session_kind: "subagent" }, facts({ parent_session_id: "p" }), { lifecycle_json: "{" }, { lifecycle_json: "null" }]) expect([payload, is(payload)]).toEqual([payload, true]);
    for (const payload of [null, "x", {}, { session_kind: null, lifecycle_json: null }, { session_kind: "", ...facts({ pinned: true, forked_from_session_id: "f" }) }]) expect(is(payload)).toBe(false);
    expect(is({ session_kind: "subagent" }, "session_event")).toBe(false);
    const w = world();
    await w.put({ payload: HUMAN });
    await w.put({ batchId: "batch-2", payload: facts({ parent_session_id: "p" }), stored: (r) => ({ ...r, kind: "session" }) });
    const r = await w.read(KEY);
    expect(r.eligible && [...new Set(r.events.map((e) => e.contentKind))]).toEqual(["other"]);
  });

  test("an id stored twice is plain words only if both copies are", async () => {
    for (const [first, second] of [["tool_use", "text"], ["text", "tool_use"], ["text", "text"]]) {
      const w = world();
      await w.put({ batchId: "batch-0", payload: HUMAN });
      await w.put({ payload: { ...AGENT, kind: first } });
      await w.put({ batchId: "batch-2", payload: { ...AGENT, kind: second }, stored: (r) => ({ ...r, record_id: "batch-1-0", revision: 2 }) });
      const r = await w.read(KEY);
      expect(r.eligible && [...new Set(r.events.filter((e) => e.actorRole === "assistant").map((e) => e.contentKind))]).toEqual([first === second ? "text" : "other"]);
    }
  });

  test("one user's session from two machines is proven machine by machine", async () => {
    const w = world();
    await w.put({ texts: ["laptop"] });
    await w.put({ texts: ["desktop"], origin: "origin-2", batchId: "batch-2" });
    const r = await w.read(KEY);
    expect(w.manifests.size).toBe(2);
    expect(r.eligible && r.events.map((e) => e.content)).toEqual(["laptop", "desktop"]);
  });

  test("a second user's part refuses the whole session, even with a pointer that names the caller", async () => {
    const w = world();
    await w.put();
    await w.put({ user: "user-2", batchId: "batch-2" });
    expect(await w.read(KEY)).toEqual(refused("unverifiable_origin"));
    expect(w.reads()).toBe(0);
    // A wrong index row does not help: the manifest is checked against its pointer and no page is served.
    w.edit((p) => ({ ...p, user_id: TENANT.userId }));
    await expect(w.read(KEY)).rejects.toThrow("Canonical session read refused");
  });

  test("ONE stored line from another origin refuses the session, wherever it is", async () => {
    for (const at of [0, 1, 2]) {
      const w = world();
      let n = 0;
      await w.put({ texts: ["a", "b", "c"], stored: (r) => (n++ === at ? { ...r, origin_id: "origin-9" } : r) });
      expect([at, await w.read(KEY)]).toEqual([at, refused("unverifiable_origin")]);
    }
  });

  test("a superseded or deleted line from another origin still refuses: the proof runs before lines are folded", async () => {
    const w = world();
    await w.put({ stored: (r) => ({ ...r, origin_id: "origin-9", record_id: "same", revision: 1 }) });
    await w.put({ batchId: "batch-2", stored: (r) => ({ ...r, record_id: "same", revision: 2 }) });
    expect(await w.read(KEY)).toEqual(refused("unverifiable_origin"));
  });

  test("relay turns and the legacy export are never an upload, even under the caller's own machine id", async () => {
    for (const origin of [TURN_ORIGIN_ID, LEGACY_EXPORT_ORIGIN_ID]) {
      const w = world();
      await w.put({ stored: (r) => ({ ...r, origin_id: origin }) });
      expect(await w.read(KEY)).toEqual(refused("unverifiable_origin"));
    }
  });

  test("courier pointers (jsonl, or a machine id without the user in it) are refused before any object is read", async () => {
    for (const edit of [{ raw_format: "jsonl" }, { machine_id: "m-1" }, { machine_id: `srv_${"g".repeat(32)}` }]) {
      const w = world();
      await w.put();
      w.edit((p) => ({ ...p, ...edit }));
      expect(await w.read(KEY)).toEqual(refused("unverifiable_origin"));
      expect(w.reads()).toBe(0);
    }
  });

  test("the manifest's own writer, epochs, user and workspace are part of the proof; a missing origin is not one", async () => {
    const w = world();
    await w.put();
    const manifest = [...w.manifests.values()][0]!;
    const records = [{ origin_id: "origin-1" }] as any[];
    const proof = proveUploads(TENANT.workspaceId, TENANT.userId, "sess-1");
    const parts = (m: ManifestV1, r = records) => () => proof.parts([{ manifest: m, records: r }]);
    expect(manifest.session.machine_id).toBe(liveMachineId(TENANT.workspaceId, "origin-1", TENANT.userId));
    expect(parts(manifest)).not.toThrow();
    const e = manifest.raw.epochs[0]!;
    for (const m of [
      { ...manifest, raw: { ...manifest.raw, owner: "backfill" } },
      { ...manifest, raw: { ...manifest.raw, epochs: [e, { ...e, opened_by: "export" }] } },
      { ...manifest, session: { ...manifest.session, workspace_id: "ws-b" } },
      { ...manifest, session: { ...manifest.session, machine_id: liveMachineId(TENANT.workspaceId, "origin-1", "") } },
      { ...manifest, extensions: { ...manifest.extensions, "96bulls": { ...(manifest.extensions as any)["96bulls"], user_id: "user-2" } } },
      { ...manifest, extensions: {} },
    ]) expect(parts(m as ManifestV1)).toThrow();
    for (const origin of [undefined, null, "", 7]) expect(parts(manifest, [...records, { origin_id: origin }])).toThrow();
    expect(() => proveUploads("ws-b", TENANT.userId, "sess-1").parts([{ manifest, records }])).toThrow();
    expect(() => proveUploads(TENANT.workspaceId, "user-2", "sess-1").parts([{ manifest, records }])).toThrow();
    // The original id: absent, not text, or another one. One such manifest among good ones is enough.
    const bulls = (manifest.extensions as any)["96bulls"];
    expect(bulls.canonical_session_id).toBe("sess-1");
    for (const canonical_session_id of [undefined, null, "", 7, "sess:1"]) {
      const bad = { ...manifest, extensions: { ...manifest.extensions, "96bulls": { ...bulls, canonical_session_id } } } as ManifestV1;
      expect(() => proof.parts([{ manifest, records }, { manifest: bad, records }])).toThrow();
    }
  });
});

describe("what a read refuses", () => {
  test("a workspace nobody verified: no check, no read; the list takes exact ids only", async () => {
    const w = world({ verifiedWorkspaces: parseVerifiedWorkspaces("org-b/ws-a,org-a/ws-b") });
    await w.put();
    expect(await w.read(KEY)).toEqual(refused("workspace_not_verified"));
    expect([w.checks.length, w.reads()]).toEqual([0, 0]);
    const list = parseVerifiedWorkspaces(" o1/ws-a, ,o2/default");
    expect([list.has("o1", "ws-a"), list.has("o2", "default"), list.has("o1", "default"), parseVerifiedWorkspaces(undefined).has("o1", "ws-a")]).toEqual([true, true, false, false]);
    for (const raw of ["*", "o1/ws-a,*", "o1/*", "ws-a", "/ws-a", "o1/", "o1 /ws-a"]) expect(() => parseVerifiedWorkspaces(raw)).toThrow("wildcard");
  });

  test("the SQL refusal, before the read, after it, and when the read itself failed", async () => {
    for (const v of ["not_found", "not_owner", "multiple_owners"] as const) {
      const before = world({ verdicts: [v] });
      await before.put();
      expect([await before.read(KEY), before.reads()]).toEqual([refused(v), 0]);
      const after = world({ verdicts: ["eligible", v] });
      await after.put();
      expect(await after.read(KEY)).toEqual(refused(v));
    }
    // Erased while the objects were going away: the answer is the erase, not an outage.
    const gone = world({ verdicts: ["eligible", "not_found"] });
    const { parts } = await gone.put();
    await gone.store.delete(objectKey(parts[0]!.chunkKey));
    expect(await gone.read(KEY)).toEqual(refused("not_found"));
  });

  test("a failed check is never an answer", async () => {
    for (const at of [1, 2]) {
      let n = 0;
      const w = world({ check: async () => { if (++n === at) throw new Error("db down"); return "eligible"; } });
      await w.put();
      await expect(w.read(KEY)).rejects.toThrow("db down");
    }
  });

  test("changed or missing stored bytes are an outage, never a page", async () => {
    for (const bytes of [new TextEncoder().encode("other bytes"), undefined]) {
      const w = world();
      const { parts } = await w.put();
      const key = objectKey(parts[0]!.chunkKey);
      await w.store.delete(key);
      if (bytes) await w.store.put(key, bytes);
      await expect(w.read(KEY)).rejects.toThrow();
    }
  });

  test("over the size bound is too_large, a permanent answer", async () => {
    const w = world({ scopeBytes: 64 });
    await w.put({ texts: ["x".repeat(500)] });
    expect(await w.read(KEY)).toEqual(refused("too_large"));
  });

  test("a read past the deadline is an outage", async () => {
    const w = world({ deadlineMs: 20 });
    await w.put();
    w.onPointers(() => new Promise(() => {}));
    await expect(w.read(KEY)).rejects.toThrow("Canonical session read refused");
  });
});

describe("the decision point", () => {
  test("a same-owner replacement after the read's own pointer reread is never released as the proven session", async () => {
    // Pointer reads 1 and 2 are the read's; the upload lands during the check that follows them.
    const upload = (w: ReturnType<typeof world>, everyTime: boolean) => {
      let checks = 0;
      return async () => { checks++; if (checks === 2 || (everyTime && checks % 2 === 0)) await w.put({ texts: ["new"], batchId: `late-${crypto.randomUUID()}` }); return "eligible" as const; };
    };
    let hook = async (): Promise<ShareCheckVerdict> => "eligible";
    const w = world({ check: () => hook() });
    await w.put({ texts: ["old"] });
    hook = upload(w, false);
    const r = await w.read(KEY);
    expect(r.eligible && r.events.map((e) => e.content)).toEqual(["old", "new"]);

    hook = async () => "eligible";
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible || !first.nextCursor) throw new Error("no cursor");
    hook = upload(w, false);
    await expect(w.read({ ...KEY, limit: 1, cursor: first.nextCursor })).rejects.toMatchObject({ name: "share_generation_changed" });
    // Never still: the first page gives up after one retry.
    let n = 0;
    hook = async () => { await w.put({ texts: ["x"], batchId: `always-${n++}` }); return "eligible"; };
    await expect(w.read(KEY)).rejects.toMatchObject({ name: "share_generation_changed" });
  });

  test("a withdrawal only the ledger's fence knows refuses, before the read, after it and when the read failed", async () => {
    for (const at of [1, 2]) {
      let n = 0;
      const w = world({ fenced: async () => ({ withdrawn: ++n >= at, lastResetAtMs: 0 }) });
      await w.put();
      expect([at, await w.read(KEY), w.reads() > 0]).toEqual([at, refused("not_found"), at === 2]);
    }
    const down = world({ fenced: async () => { throw new Error("fence unreadable"); } });
    await down.put();
    await expect(down.read(KEY)).rejects.toThrow("fence unreadable");
  });

  test("one stored line from before the last reset refuses the whole session, however much was uploaded since", async () => {
    let lastResetAtMs = 0;
    const oldest: unknown[] = [];
    const w = world({ fenced: async () => ({ withdrawn: false, lastResetAtMs }), check: async (_k, at) => { oldest.push(at); return "eligible"; } });
    await w.put({ texts: ["deleted"] });
    expect((await w.read(KEY)).eligible).toBe(true);
    // SQL is told the same: not read yet, then the oldest line's time.
    expect(oldest[0]).toBe("infinity");
    expect(Math.abs(Date.parse(String(oldest[1])) - Date.now())).toBeLessThan(60_000);
    lastResetAtMs = Date.now() + 1;
    await Bun.sleep(5);
    expect(await w.read(KEY)).toEqual(refused("not_found"));
    await w.put({ texts: ["new"], batchId: "since" });
    expect(await w.read(KEY)).toEqual(refused("not_found"));

    // Clocks may differ by up to the margin, as the drain allows: a line that looks up to 5 minutes newer still refuses.
    expect(SHARE_RESET_MARGIN_MS).toBe(RESET_MARGIN_DEFAULT_MS);
    const fresh = world({ fenced: async () => ({ withdrawn: false, lastResetAtMs }) });
    await fresh.put({ texts: ["only new"] });
    for (const [ago, shown] of [[-60_000, false], [0, false], [240_000, false], [360_000, true]] as const) {
      lastResetAtMs = Date.now() - ago;
      const r = await fresh.read(KEY);
      expect([ago, r.eligible ? r.events.map((e) => e.content) : r]).toEqual([ago, shown ? ["only new"] : refused("not_found")]);
    }
  });

  test("the boundary: a withdrawal after its own last check is not seen by this page, and stops the next one", async () => {
    let withdrawn = false;
    const w = world({ fenced: async () => ({ withdrawn, lastResetAtMs: 0 }) });
    await w.put({ texts: ["1", "2"] });
    // Pointer reads 1 and 2 are the read's, 3 is the generation check after the last refusal.
    w.onPointers(async (n) => { if (n === 3) withdrawn = true; });
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible || !first.nextCursor) throw new Error("no page");
    expect(await w.read({ ...KEY, limit: 1, cursor: first.nextCursor })).toEqual(refused("not_found"));
  });

  test("a stalled final check is an outage, quickly, and gives the slot back", async () => {
    for (const stalled of ["check", "generation"] as const) {
      let n = 0;
      const w = world({ finalCheckMs: 20, finalBackstopMs: 30,
        ...(stalled === "check" ? { check: () => (++n % 2 === 0 ? new Promise<never>(() => {}) : Promise.resolve("eligible" as const)) } : { generation: () => new Promise<never>(() => {}) }) });
      await w.put();
      const from = performance.now();
      for (let i = 0; i < 3; i++) await expect(w.read(KEY)).rejects.toThrow("did not finish in time");
      expect(performance.now() - from).toBeLessThan(1500);
    }
  });

  test("a stalled final check on a dead connection keeps its slot until the backstop", async () => {
    let queries = 0;
    const w = world({ finalCheckMs: 10, finalBackstopMs: 900, deadlineMs: 300, generation: () => { queries++; return new Promise<never>(() => {}); } });
    await w.put();
    const ask = () => w.read(KEY).then(() => "page", (e: Error) => e.message);
    expect(await ask()).toContain("did not finish in time");
    // The same link asking again waits for the slot and gives up: no second query joins the first.
    expect(await ask()).not.toContain("did not finish");
    expect(queries).toBe(1);
    await Bun.sleep(900);
    expect(await ask()).toContain("did not finish in time");
    expect(queries).toBe(2);
  });

  test("a final check that is only slow frees its slot when it ends, not before and not at the backstop", async () => {
    let queries = 0, end = () => {};
    const w = world({ finalCheckMs: 10, deadlineMs: 300, generation: () => { queries++; return new Promise<string>((done) => { end = () => done("late"); }); } });
    await w.put();
    const ask = () => w.read(KEY).then(() => "page", (e: Error) => e.message);
    expect(await ask()).toContain("did not finish in time");
    expect(await ask()).not.toContain("did not finish");
    expect(queries).toBe(1);
    end();
    await Bun.sleep(1);
    expect(await ask()).toContain("did not finish in time");
    expect(queries).toBe(2);
    end();
  });

  test("the refusals after a failed read keep its slot until they end", async () => {
    let asked = 0, end = () => {};
    // Every second check is the one after the failed read.
    const w = world({ finalCheckMs: 10, deadlineMs: 300, source: async () => { throw new Error("store down"); },
      check: () => (++asked % 2 ? Promise.resolve("eligible" as const) : new Promise((done) => { end = () => done("eligible"); })) });
    const ask = () => w.read(KEY).then(() => "page", (e: Error) => e.message);
    expect(await ask()).toContain("did not finish in time");
    expect(await ask()).not.toContain("did not finish");
    expect(asked).toBe(3); // Only its first check: it never had the slot, so nothing joined the slow one.
    end();
    await Bun.sleep(1);
    asked = 0;
    expect(await ask()).toContain("did not finish in time");
    expect(asked).toBe(2);
    end();
  });

  test("the backstop is above every limit of the real lookups added up", async () => {
    // Each statement at its limit and COMMIT failing: the most statements a lookup can send.
    let ms = 0;
    const run = poolTenantRunner({ async connect() {
      ms += READ_POOL_CONNECT_MS;
      return { release() {}, async query(text: string) {
        ms += READ_POOL_STATEMENT_MS;
        if (text === "COMMIT") throw new Error("statement timeout");
        return { rows: text.includes("session_share_check_for") ? [{ verdict: "eligible" }] : [] };
      } };
    } });
    const { sessionId, source, orgId, workspaceId } = KEY;
    await expect(sqlSessionShareCheck(run, "objects")(KEY, "infinity")).rejects.toThrow("statement timeout");
    await expect(sqlCanonicalPointers(run).pointers({ sessionId, source, orgId, workspaceId })).rejects.toThrow("statement timeout");
    expect(ms).toBe(26_000);
    for (const fenceMs of [3000, 60_000]) expect(shareFinalBackstopMs(fenceMs)).toBe(ms + fenceMs + 1000);
  });

  test("an alias id no pointer carries is not_found, never an empty transcript", async () => {
    const w = world();
    await w.put();
    for (const sessionId of ["alias-of-sess-1", "no-such-session"]) expect(await w.read({ ...KEY, sessionId })).toEqual(refused("not_found"));
    expect(w.reads()).toBe(0);
  });
});

describe("the S3 ledger's fence, written by the ledger itself", () => {
  const who = { ...TENANT, source: "claude", sessionId: "sess-1" };
  const select = (store: ObjectStore, enabled: boolean, sessions: [string, string][] = [["claude", "sess-1"]]) =>
    s3Ledger(store, "96bulls").setSessionUploads({ tenant: TENANT, originId: "origin-1", sessions, enabled });

  test("absent: nothing withdrawn; a deselection refuses exactly that session for that user, also after it is lifted", async () => {
    const { store } = world();
    expect((await shareFenced(store, "96bulls", who)).withdrawn).toBe(false);
    await select(store, false);
    expect((await shareFenced(store, "96bulls", who)).withdrawn).toBe(true);
    for (const other of [{ source: "codex" }, { sessionId: "sess-2" }, { userId: "user-2" }, { workspaceId: "ws-b" }, { orgId: "org-b" }])
      expect([other, (await shareFenced(store, "96bulls", { ...who, ...other })).withdrawn]).toEqual([other, false]);
    // Turned on again: the old lines are still stored, so it stays withdrawn for exactly that session and user.
    await select(store, true);
    expect((await shareFenced(store, "96bulls", who)).withdrawn).toBe(true);
    expect((await shareFenced(store, "96bulls", { ...who, sessionId: "sess-2" })).withdrawn).toBe(false);
    // Turning on what was never off marks nothing.
    await select(store, true, [["claude", "sess-2"]]);
    expect((await shareFenced(store, "96bulls", { ...who, sessionId: "sess-2" })).withdrawn).toBe(false);
  });

  test("a pending deselection refuses; a running reset, a pending one and an unreadable fence throw", async () => {
    const { store } = world();
    const key = objectKey(s3LedgerKeys("96bulls", TENANT).fence);
    const put = async (doc: unknown) => { await store.put(key, new TextEncoder().encode(JSON.stringify(doc))); };
    const base = newFence();
    await put({ ...base, v: 2, pending: { k: { kind: "selection", originId: "o-9", sessions: [["claude", "sess-1"]] } } });
    expect((await shareFenced(store, "96bulls", who)).withdrawn).toBe(true);
    await put({ ...base, v: 2, pending: { k: { kind: "reset", requestId: "r" } } });
    await expect(shareFenced(store, "96bulls", who)).rejects.toThrow("reset");
    await put({ ...base, resets: 1, resetRequests: { r: null } });
    await expect(shareFenced(store, "96bulls", who)).rejects.toThrow("reset");
    await put({ ...base, resets: 1, resetsCompleted: 1, resetRequests: { r: 0 } });
    expect((await shareFenced(store, "96bulls", who)).withdrawn).toBe(false);
    await put({ broken: true });
    await expect(shareFenced(store, "96bulls", who)).rejects.toThrow();
  });
});

describe("read slots", () => {
  const never = new AbortController().signal;
  const settle = () => Bun.sleep(1);

  test("two run, one per session; a busy link fills neither the slots nor the queue", async () => {
    const take = shareReadSlots(2, 8, 3);
    const got: string[] = [], release: Record<string, () => void> = {};
    const want = (session: string, name: string, signal = never) => take(session, signal).then((r) => { got.push(name); release[name] = r; }, (e: Error) => { got.push(`${name}: ${e.message}`); });
    for (const n of ["a1", "a2", "a3", "a4", "a5"]) void want("a", n);
    void want("b", "b1");
    void want("c", "c1");
    await settle();
    expect(got).toEqual(["a1", "a5: too many share reads", "b1"].sort((x, y) => got.indexOf(x) - got.indexOf(y)));
    release.b1!();
    await settle();
    expect(got.at(-1)).toBe("c1"); // a2 was first in line, but a1 still runs.
    release.a1!();
    await settle();
    expect(got.at(-1)).toBe("a2");
  });

  test("releasing twice frees one slot, not somebody else's", async () => {
    const take = shareReadSlots(1, 8, 3);
    const first = await take("a", never);
    const waiting = take("a", never);
    first();
    const held = await waiting;
    first();
    let third = false;
    const last = take("a", never).then((r) => { third = true; return r; });
    await settle();
    expect(third).toBe(false);
    held();
    (await last)();
  });

  test("a waiting read leaves at its deadline or when the reader goes away, and its place is free again", async () => {
    const take = shareReadSlots(1, 1, 1);
    const release = await take("a", never);
    const gone = new AbortController();
    const waiting = take("b", gone.signal);
    await expect(take("c", never)).rejects.toThrow("too many");
    gone.abort();
    await expect(waiting).rejects.toThrow("gave up");
    await expect(take("b", gone.signal)).rejects.toThrow();
    const c = take("c", never);
    release();
    (await c)();
    (await take("d", never))();
  });

  test("a read past its deadline keeps its slot until its work has ended, so live reads never exceed the limit", async () => {
    let live = 0, most = 0;
    const ends: Array<() => void> = [];
    // Ignores its abort signal, as work that is already in flight can.
    const w = world({ deadlineMs: 15, source: async () => { most = Math.max(most, ++live); await new Promise<void>((r) => ends.push(r)); live--; throw new Error("late"); } });
    const ask = (id: string) => w.read({ ...KEY, sessionId: id }).then(() => "page", () => "failed");
    expect(await Promise.all(["s1", "s2", "s3", "s4"].map(ask))).toEqual(["failed", "failed", "failed", "failed"]);
    expect([live, most]).toEqual([2, 2]); // s3 and s4 never started.
    expect(await ask("s5")).toBe("failed");
    expect([live, most]).toEqual([2, 2]);
    ends.splice(0).forEach((f) => f());
    await settle();
    const again = ask("s6");
    await settle();
    expect([live, most]).toEqual([1, 2]);
    ends.splice(0).forEach((f) => f());
    expect(await again).toBe("failed");
  });

  test("a reader who disconnects ends the read", async () => {
    const reader = new AbortController();
    let seen: AbortSignal | undefined;
    const w = world({ source: (_i, _p, signal) => { seen = signal; return new Promise((_, no) => signal.addEventListener("abort", () => no(new Error("aborted")))); } });
    const r = w.read({ ...KEY, signal: reader.signal });
    await settle();
    reader.abort();
    await expect(r).rejects.toThrow("aborted");
    expect(seen!.aborted).toBe(true);
  });
});

describe("paging", () => {
  test("pages join without a gap; every page checks twice and proves everything again", async () => {
    const w = world();
    await w.put({ texts: ["1", "2", "3", "4", "5"] });
    const seen: string[] = [];
    let cursor: string | undefined, pages = 0;
    do {
      const r = await w.read({ ...KEY, limit: 2, ...(cursor ? { cursor } : {}) });
      if (!r.eligible) throw new Error(r.reason);
      seen.push(...r.events.map((e) => e.content));
      cursor = r.nextCursor ?? undefined;
      if (cursor) expect(cursor.startsWith(SHARE_CURSOR_PREFIX)).toBe(true);
      pages++;
    } while (cursor);
    expect([seen, pages, w.checks.length]).toEqual([["1", "2", "3", "4", "5"], 3, 6]);
  });

  test("an upload between pages is share_generation_changed; one during the first page is retried once", async () => {
    const w = world();
    await w.put({ texts: ["1", "2", "3"] });
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible || !first.nextCursor) throw new Error("no cursor");
    await w.put({ texts: ["late"], batchId: "batch-2" });
    await expect(w.read({ ...KEY, limit: 1, cursor: first.nextCursor })).rejects.toMatchObject({ name: "share_generation_changed" });

    const during = world();
    await during.put({ texts: ["1"] });
    during.onPointers(async (n) => { if (n === 2) await during.put({ texts: ["2"], batchId: "batch-2" }); });
    const r = await during.read(KEY);
    expect(r.eligible && r.events.map((e) => e.content)).toEqual(["1", "2"]);

    const always = world();
    await always.put();
    always.onPointers(async (n) => { if (n % 2 === 0) await always.put({ batchId: `batch-${n}` }); });
    await expect(always.read(KEY)).rejects.toMatchObject({ name: "share_generation_changed" });
  });

  test("another user's line that lands between pages stops the next page", async () => {
    const w = world();
    await w.put({ texts: ["1", "2"] });
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible || !first.nextCursor) throw new Error("no cursor");
    await w.put({ user: "user-2", batchId: "batch-2" });
    expect(await w.read({ ...KEY, limit: 1, cursor: first.nextCursor })).toEqual(refused("unverifiable_origin"));
  });

  test("malformed cursors, /events cursors and another session's are share_cursor_invalid", async () => {
    const w = world();
    await w.put({ texts: ["1", "2"] });
    const first = await w.read({ ...KEY, limit: 1 });
    if (!first.eligible || !first.nextCursor) throw new Error("no cursor");
    const [generation, inner] = JSON.parse(Buffer.from(first.nextCursor.slice(SHARE_CURSOR_PREFIX.length), "base64url").toString("utf8")) as [string, string];
    const { decodeCursor, encodeCursor } = await import("../cursor.ts");
    const other = SHARE_CURSOR_PREFIX + Buffer.from(JSON.stringify([generation, encodeCursor({ ...decodeCursor(inner)!, sessionId: "sess-2" })])).toString("base64url");
    for (const cursor of ["x", SHARE_CURSOR_PREFIX, `${SHARE_CURSOR_PREFIX}e30`, first.nextCursor.replace(SHARE_CURSOR_PREFIX, "b96c1:"), other])
      await expect(w.read({ ...KEY, cursor })).rejects.toMatchObject({ name: "share_cursor_invalid" });
  });
});

test("as service-canonical.ts wires it: the read, the generation and the fence agree over the service's own store", async () => {
  const root = mkdtempSync(join(tmpdir(), "share-wired-"));
  cleanups.push(() => rmSync(root, { recursive: true, force: true }));
  const env = { RELAYHISTORY_SELFHOST_READ_API: "true", LOCKER_PROVIDER: "fs", LOCKER_BUCKET: "b", LOCKER_FS_ROOT: root, PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls" };
  const { store, provider, bucket } = buildLockerStore(env);
  const p = await prepareDelivery(TENANT, await batch([record({ record_id: "r1" })]));
  const { manifests: [m] } = await writeBatchObjects({ store, keyRoot: "96bulls", sleep: async () => {} }, { ...TENANT, originId: "origin-1", batchDigest: p.batchDigest, records: p.records });
  const id = canonicalManifestIdentity(m!.manifest);
  const row = { org_id: "org-a", workspace_id: "ws-a", harness: "claude", session_id: id.sessionId, machine_id: id.machineId, user_id: "user-1", storage_provider: provider, bucket,
    manifest_key: m!.key, content_sha256: m!.manifest.raw.content_sha256, raw_format: "ndjson", revision: m!.manifest.revision, deleted_at: null };
  const canonical = (await serviceCanonicalDeps(env, async (_o, _w, work) => work({ query: async () => ({ rows: [row] as never[] }) })))!;
  const read = sessionShareTranscript({ check: async () => "eligible", fenced: canonical.shareFenced!, verifiedWorkspaces: parseVerifiedWorkspaces("org-a/ws-a"), ...canonical.share });
  const r = await read(KEY);
  expect(r.eligible && r.events.map((e) => e.content)).toEqual(["hello"]);
  // A pointer query on a dead connection never answers: the source itself still ends when its signal does.
  const dead = (await serviceCanonicalDeps(env, () => new Promise<never>(() => {})))!;
  await expect(dead.share.source({ orgId: "org-a", workspaceId: "ws-a", source: "claude", sessionId: "sess-1" }, proveUploads("ws-a", "user-1", "sess-1"), AbortSignal.timeout(10))).rejects.toThrow("aborted");
  await s3Ledger(store, "96bulls").setSessionUploads({ tenant: TENANT, originId: "origin-1", sessions: [["claude", "sess-1"]], enabled: false });
  expect(await read(KEY)).toEqual(refused("not_found"));
});

test("the share read has its own 32 MiB cap: above it only the share is refused, and a lower operator setting still holds", async () => {
  const MiB = 1024 * 1024, env = { RELAYHISTORY_SELFHOST_READ_API: "true", LOCKER_PROVIDER: "fs", LOCKER_BUCKET: "b", PIPELINE_ORG_FROM_PREFIX: "true", PIPELINE_KEY_PREFIX: "96bulls", READ_API_CANONICAL_DEADLINE_MS: "60000" };
  /** One session of 135 lines in four uploads, the last line `pad` letters long. Short words, since a long run of one letter is scrubbed; below the 256 KiB a stored line keeps. */
  const stored = async (pad: number) => {
    const root = mkdtempSync(join(tmpdir(), "share-cap-"));
    cleanups.push(() => rmSync(root, { recursive: true, force: true }));
    const { store, provider, bucket } = buildLockerStore({ ...env, LOCKER_FS_ROOT: root });
    let m: Awaited<ReturnType<typeof writeBatchObjects>>["manifests"][number] | undefined;
    for (const [n, lines] of [33, 34, 34, 34].entries()) {
      const p = await prepareDelivery(TENANT, await batch(Array.from({ length: lines }, (_, i) => {
        const r = record({ record_id: `r-${n}-${i}` });
        return { ...r, payload: { ...(r.payload as object), text: "a b ".repeat(62_500).slice(0, n === 3 && i === 33 ? pad : 250_000) } };
      })));
      m = (await writeBatchObjects({ store, keyRoot: "96bulls", sleep: async () => {} }, { ...TENANT, originId: "origin-1", batchDigest: p.batchDigest, records: p.records })).manifests[0]!;
    }
    const id = canonicalManifestIdentity(m!.manifest);
    const row = { org_id: "org-a", workspace_id: "ws-a", harness: "claude", session_id: id.sessionId, machine_id: id.machineId, user_id: "user-1", storage_provider: provider, bucket,
      manifest_key: m!.key, content_sha256: m!.manifest.raw.content_sha256, raw_format: "ndjson", revision: m!.manifest.revision, deleted_at: null };
    const asks = async (scopeBytes: string) => {
      const canonical = (await serviceCanonicalDeps({ ...env, LOCKER_FS_ROOT: root, READ_API_CANONICAL_SCOPE_BYTES: scopeBytes }, async (_o, _w, work) => work({ query: async () => ({ rows: [row] as never[] }) })))!;
      const share = await sessionShareTranscript({ check: async () => "eligible", fenced: canonical.shareFenced!, verifiedWorkspaces: parseVerifiedWorkspaces("org-a/ws-a"), ...canonical.share })({ ...KEY, limit: 1 });
      const ordinary = await canonical.events.source({ orgId: "org-a", workspaceId: "ws-a", source: "claude", sessionId: "sess-1" }, new AbortController().signal)
        .then((r) => r.rows.filter((x) => x.table === "convergence_events").length, (e) => e.details);
      return { share: share.eligible ? "served" : share.reason, ordinary };
    };
    return { raw: m!.manifest.raw.raw_bytes as number, asks };
  };
  const exact = 32 * MiB - (await stored(0)).raw;
  expect(exact).toBeGreaterThan(0);
  expect(exact).toBeLessThan(250_000);

  const at = await stored(exact);
  expect(at.raw).toBe(32 * MiB);
  expect(await at.asks("")).toEqual({ share: "served", ordinary: 135 });
  expect(await at.asks("128MiB")).toEqual({ share: "served", ordinary: 135 });
  expect(await at.asks("16MiB")).toEqual({ share: "too_large", ordinary: ["scope_too_large"] });

  const above = await stored(exact + 1);
  expect(above.raw).toBe(32 * MiB + 1);
  expect(await above.asks("128MiB")).toEqual({ share: "too_large", ordinary: 135 });
  expect(await above.asks("")).toEqual({ share: "too_large", ordinary: ["scope_too_large"] });
}, 300_000);
