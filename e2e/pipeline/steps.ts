/**
 * The pipeline e2e steps: one synthetic session driven through every piece of the pipeline, each piece asserted
 * on its own line. Black-box over HTTP where the piece has an HTTP surface, and read back from the real MinIO
 * and Postgres where the piece's output is storage. Bounded waits only; no model calls; no network beyond the
 * stack. The step ids are the contract with flows/lib/classify.mjs (which steps a "targeted" run selects).
 */
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { zstdDecompressSync } from "node:zlib";
import { mintToken } from "../../src/alleyoop/auth.ts";
import { runCourierOnce } from "../../src/alleyoop/courier.ts";
import { fixedBearerToken } from "../../src/alleyoop/relay-auth-token.ts";
import { readSummaryObject } from "../../src/bob-costas/summary-objects.ts";
import { createHash } from "node:crypto";
import { createS3Eraser } from "../../src/migration/neon-s3-erasure/eraser.ts";
import { s3Ledger, s3LedgerKeys, s3LedgerObjects, fenceAuthorityKey, orgFenceAuthorityKey, sessionKeyHash, fenceEpoch } from "../../src/session-ingest/ledger-s3.ts";
import { BUFFER_STAGE_MAX_BYTES, prepareBufferedStage, putBufferedStage } from "../../src/session-ingest/staging.ts";
import { ACCEPTED_SUFFIX, DRAINED_SUFFIX, acceptedCompleteKey, drainBufferedBatches } from "../../src/session-ingest/buffered-drain.ts";
import { sweepRearmMarkers } from "../../src/session-ingest/rearm-sweeper.ts";
import { liveMachineId, type Group } from "../../src/session-ingest/writer.ts";
import type { LedgerTenant } from "../../src/session-ingest/ledger.ts";
import { deliveryAccount, servicePayload } from "../../src/session-ingest/vendor/delivery/prepare.ts";
import { masterKeyring, parseMasterKeys } from "../../src/shared/keyring.ts";
import { chunkKeys, manifestKey, objectKey, readAll, type ObjectStore } from "../../src/shared/vendor.ts";
import { TENANT_A, TENANT_B, type Tenant } from "../selfhost/stack.ts";
import { COURIER_SESSION, FENCE_AUTHORITY, FIXTURES, SOURCE, STARTED_MS, courierTranscript, deliveryBatch, type Fixture } from "./fixtures.ts";
import { CANONICAL_BUCKET, HOOP_BUCKET, HOOP_SERVICES, HOOP_TENANT, KEY_ROOT, SELFHOST_SERVICES, type PipelineStack } from "./stack.ts";
import { proveCoordinationAdvisories } from "./coordination.ts";

export type Result = "PASS" | "FAIL" | "SKIP";
export interface StepResult { id: string; title: string; result: Result; detail: string; ms: number }
class Failed extends Error {}
class Skipped extends Error {}
const must: (cond: unknown, why: string) => asserts cond = (cond, why) => { if (!cond) throw new Failed(why); };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const sha = (s: string) => createHash("sha256").update(s).digest("hex");

export interface Step {
  id: string;
  title: string;
  /** Which half of the stack the step needs: the self-host canonical path or the courier (AlleyOop) path. */
  leg: "selfhost" | "hoop" | "none";
  /** Additional workers required only by this step. */
  services?: readonly string[];
  run(ctx: Ctx): Promise<string>;
}

/** What the steps share. Later steps read what earlier ones recorded; a step whose input is missing fails, never passes. */
export interface Ctx {
  stack: PipelineStack;
  state: { courierSessionUuid?: string };
}

const ledgerTenant = (t: Tenant): LedgerTenant => ({ orgId: t.org, workspaceId: t.workspace, userId: t.sub });

/** Poll until `probe` returns a value or `ms` passes; the last observation is the failure's detail. */
async function until<T>(ms: number, every: number, probe: () => Promise<{ done: T } | { last: string }>): Promise<T> {
  const deadline = Date.now() + ms;
  let last = "";
  for (;;) {
    const r = await probe();
    if ("done" in r) return r.done;
    last = r.last;
    if (Date.now() > deadline) throw new Failed(`not within ${Math.round(ms / 1000)}s: ${last}`);
    await sleep(every);
  }
}

async function call(base: string, path: string, init: { method?: string; token?: string | null; body?: unknown; headers?: Record<string, string> } = {}) {
  const res = await fetch(`${base}${path}`, {
    method: init.method ?? (init.body === undefined ? "GET" : "POST"),
    headers: { ...(init.token ? { authorization: `Bearer ${init.token}` } : {}), ...(init.body !== undefined ? { "content-type": "application/json" } : {}), ...init.headers },
    body: init.body === undefined ? undefined : JSON.stringify(init.body),
    signal: AbortSignal.timeout(30_000),
  });
  const text = await res.text();
  let json: any = null;
  try { json = JSON.parse(text); } catch {}
  return { status: res.status, json, text };
}

/** The ingest's own log line for one request (it logs counts and the outcome class, never ids or content). */
function ingestLine(stack: PipelineStack, service: string, correlationId: string): Record<string, unknown> | undefined {
  for (const line of stack.logs(service).split("\n").reverse()) {
    if (!line.includes(correlationId)) continue;
    const at = line.indexOf("{");
    try {
      const rec = JSON.parse(line.slice(at)) as Record<string, unknown>;
      if (rec.correlation_id === correlationId && (rec.route === "delivery.batches" || rec.route === "turns.batches")) return rec;
    } catch {}
  }
  return undefined;
}

let seq = 0;
/** POST a delivery batch with a known correlation id, and read back the ingest's outcome for exactly that request. */
async function upload(stack: PipelineStack, which: "sql" | "s3", token: string, body: unknown) {
  const correlationId = `e2e-pipeline-${which}-${++seq}`;
  const base = which === "sql" ? stack.ingestUrl : stack.urls.ingestS3;
  const r = await call(base, "/v1/delivery/batches", { token, body, headers: { "x-correlation-id": correlationId } });
  const service = which === "sql" ? "session-ingest" : "session-ingest-s3";
  // The line is written before the answer, but compose's log driver can lag the socket by a moment.
  let line: Record<string, unknown> | undefined;
  for (let i = 0; i < 10 && !(line = ingestLine(stack, service, correlationId)); i++) await sleep(500);
  return { ...r, line };
}
const outcome = (u: { status: number; line?: Record<string, unknown> }) =>
  `status=${u.status} outcome=${String(u.line?.outcome ?? "?")} manifests=${String(u.line?.manifests ?? "?")} deleted=${String(u.line?.deleted ?? "?")}`;
const admitted = (u: { status: number; line?: Record<string, unknown> }) => u.status === 200 && u.line?.outcome === "accepted" && Number(u.line?.manifests) >= 1;
/** Answered 200 (the Desktop must not retry) but nothing was written: every record stale or of a deleted session. */
const notWritten = (u: { status: number; line?: Record<string, unknown> }) => u.status === 200 && Number(u.line?.manifests) === 0;

/** Server-sent events of one response, with the time each arrived. */
async function* sse(res: Response): AsyncGenerator<{ event: string; data: any; at: number }> {
  let held = "";
  for await (const bytes of res.body!.pipeThrough(new TextDecoderStream() as never) as unknown as AsyncIterable<string>) {
    const at = performance.now();
    held += bytes;
    for (let end = held.indexOf("\n\n"); end >= 0; end = held.indexOf("\n\n")) {
      const match = /^event: (.+)\ndata: (.+)$/u.exec(held.slice(0, end));
      held = held.slice(end + 2);
      if (match) yield { event: match[1]!, data: JSON.parse(match[2]!), at };
    }
  }
}
const pct = (sorted: number[], p: number) => Math.round(sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * p) - 1)]!);

async function listAll(store: ObjectStore, prefix: string): Promise<string[]> {
  const keys: string[] = [];
  let cursor: string | undefined;
  do {
    const page = await store.list(objectKey(prefix), cursor);
    keys.push(...page.items.map((i) => i.key));
    cursor = page.nextCursor;
  } while (cursor && keys.length < 20_000);
  return keys;
}

/** The session's canonical objects under the org prefix: its manifest and every chunk the manifest names. */
async function canonical(stack: PipelineStack, t: Tenant, f: Fixture) {
  const store = stack.store(CANONICAL_BUCKET);
  const keys = (await listAll(store, `${KEY_ROOT}/${t.org}`)).filter((k) => k.includes(f.sessionId));
  const manifestKey = keys.find((k) => k.endsWith("/manifest.json"));
  if (!manifestKey) return { keys, manifest: undefined, manifestKey, chunks: [] as string[] };
  const manifest = JSON.parse(Buffer.from(await readAll(await store.get(objectKey(manifestKey)))).toString("utf8")) as { revision: number; raw: { chunks: { key?: string; path?: string }[] } };
  const chunks = keys.filter((k) => k !== manifestKey);
  return { keys, manifest, manifestKey, chunks };
}

const hasEvent = (r: { json: any }, marker: string) => (r.json?.events ?? []).some((e: any) => JSON.stringify(e).includes(marker));
const listed = (r: { json: any }, id: string) => (r.json?.sessions ?? []).some((s: any) => s.sessionId === id);
const ws = (t: Tenant) => `workspace=${t.workspace}`;

export const STEPS: readonly Step[] = [
  {
    id: "coordination.advisories", title: "live collision and overlap advisories: pull, ack, isolation and durable limits", leg: "selfhost",
    services: ["coordination-advisor"],
    run: ({ stack }) => proveCoordinationAdvisories(stack),
  },
  {
    id: "upload.http", title: "a. upload over HTTP (SQL ledger): auth refusals, then admitted", leg: "selfhost",
    async run({ stack }) {
      const body = await deliveryBatch(TENANT_A, FIXTURES.http, { batch: "1", revision: 1 });
      const anonymous = await call(stack.ingestUrl, "/v1/delivery/batches", { body });
      must(anonymous.status === 401, `no token: ${anonymous.status}`);
      const readOnly = await call(stack.ingestUrl, "/v1/delivery/batches", { token: stack.tokens.aReadOnly, body });
      must(readOnly.status === 403, `read-only token: ${readOnly.status}`);
      const u = await upload(stack, "sql", stack.tokens.a, body);
      must(admitted(u) && typeof u.json?.receiptId === "string", `upload: ${outcome(u)} ${u.text.slice(0, 160)}`);
      return `no_token=401 read_only=403 ${outcome(u)}`;
    },
  },
  {
    id: "work-groups.hosted-evidence",
    title: "hosted-shaped sessions with seeded downstream evidence form a routed task group with agents",
    leg: "selfhost",
    services: ["work-groups-producer"],
    async run({ stack }) {
      const fixtures = [FIXTURES.workGroupA, FIXTURES.workGroupB] as const;
      for (const [index, fixture] of fixtures.entries()) {
        const uploaded = await upload(stack, "sql", stack.tokens.a, await deliveryBatch(TENANT_A, fixture, {
          batch: `work-groups-${index + 1}`, revision: 1, agentName: index === 0 ? "relay-alpha" : "relay-beta",
        }));
        must(admitted(uploaded), `work-group upload ${index + 1}: ${outcome(uploaded)}`);
      }
      await until(120_000, 1_000, async () => {
        const rows = stack.sql(`SELECT count(*) FROM sessions.session_directory
          WHERE org_id='${TENANT_A.org}' AND workspace_id='${TENANT_A.workspace}'
            AND session_id IN ('${fixtures[0].sessionId}','${fixtures[1].sessionId}')
            AND event_projection_ready`)[0]?.[0];
        return rows === "2" ? { done: true } : { last: `ready=${rows ?? "0"}` };
      });

      // Public delivery intentionally drops trajectory fields, so this black-box step seeds the already-proven
      // storage boundary. The trusted-import writer-path test proves atomic title/locator derivation; this step
      // covers the downstream producer, snapshot ACLs and public route.
      stack.sql(`UPDATE sessions.session_directory SET
          task_title='Ship hosted evidence',
          task_title_event=jsonb_build_object(
            'session_id',session_id,'event_id','e2e-title-'||session_id,'machine_id','e2e-machine',
            'kind','trajectory','source',harness,'ts','2026-12-07T00:00:00.000Z',
            'fingerprint','s30123456789abcd')
        WHERE org_id='${TENANT_A.org}' AND workspace_id='${TENANT_A.workspace}'
          AND session_id IN ('${fixtures[0].sessionId}','${fixtures[1].sessionId}');
        DELETE FROM sessions.session_intel_controls WHERE feature='work_groups'
          AND (scope='global' OR (org_id='${TENANT_A.org}' AND workspace_id='${TENANT_A.workspace}'));
        INSERT INTO sessions.session_intel_controls(scope,feature,enabled,updated_by)
          VALUES('global','work_groups',true,'pipeline-e2e');
        INSERT INTO sessions.session_intel_controls(scope,org_id,workspace_id,feature,enabled,updated_by)
          VALUES('workspace','${TENANT_A.org}','${TENANT_A.workspace}','work_groups',true,'pipeline-e2e');`);

      const page = await until(120_000, 1_000, async () => {
        const response = await call(stack.readUrl, `/v1/session-intel/work-groups?workspace=${TENANT_A.workspace}`, { token: stack.tokens.a });
        const group = response.json?.groups?.find((candidate: any) => candidate.summary === "Ship hosted evidence");
        return response.status === 200 && group?.memberCount === 2
          ? { done: { response, group } }
          : { last: `status=${response.status} groups=${response.json?.groups?.length ?? 0}` };
      });
      must(page !== undefined, "work-groups route returned no page");
      const names = page.group.members.map((member: any) => member.displayName).sort();
      must(JSON.stringify(names) === JSON.stringify(["relay-alpha", "relay-beta"]), `agents=${JSON.stringify(names)}`);
      must(page.group.members.every((member: any) => member.membershipEvidence?.[0]?.eventId?.startsWith("e2e-title-")),
        "a task-group member lacks its declaration event");
      const unlisted = await call(stack.readUrl, `/v1/session-intel/work-groups?${ws(TENANT_B)}`, { token: stack.tokens.b });
      must(unlisted.status === 501 && unlisted.json?.error?.reason === "work_groups_workspace_not_enabled",
        `unlisted workspace: status=${unlisted.status} reason=${unlisted.json?.error?.reason}`);
      return `uploads=2 seeded_evidence=2 task_group=1 members=2 agents=${names.join(",")} unlisted_workspace=501`;
    },
  },
  {
    id: "upload.s3_ledger", title: "a. upload over the S3 ledger (INGEST_LEDGER=s3): refused until the fence-authority marker, then admitted", leg: "selfhost",
    async run({ stack }) {
      const body = await deliveryBatch(TENANT_B, FIXTURES.s3, { batch: "1", revision: 1 });
      const store = stack.store(CANONICAL_BUCKET);
      const marker = objectKey(fenceAuthorityKey(KEY_ROOT));
      must(!(await store.head(marker)), "a fence-authority marker exists before the test wrote one");
      const before = await upload(stack, "s3", stack.tokens.b, body);
      must(before.status === 503 && !admitted(before), `without the marker: ${outcome(before)}`);
      const reason = JSON.stringify(before.line ?? {}) + before.text;
      must(/fence_authority_missing/u.test(reason), `refusal reason is not ledger_fence_authority_missing: ${reason.slice(0, 200)}`);
      await store.put(marker, new TextEncoder().encode(JSON.stringify(FENCE_AUTHORITY)), { ifNoneMatch: true });
      const after = await upload(stack, "s3", stack.tokens.b, body);
      must(admitted(after), `with the marker: ${outcome(after)} ${after.text.slice(0, 160)}`);
      const batchKey = s3LedgerKeys(KEY_ROOT, ledgerTenant(TENANT_B)).batch(FIXTURES.s3.originId, body.batch.batch_id);
      const record = JSON.parse(Buffer.from(await readAll(await store.get(objectKey(batchKey)))).toString("utf8")) as { state: string; receiptId: string };
      must(record.state === "committed" && record.receiptId === after.json?.receiptId, `S3 batch record: ${record.state} receipt_match=${record.receiptId === after.json?.receiptId}`);
      const sqlBatches = stack.sql(`SELECT count(*) FROM sessions.ingest_batches WHERE org_id = '${TENANT_B.org}'`)[0]?.[0];
      must(sqlBatches === "0", `the S3 path wrote SQL ingest_batches rows: ${sqlBatches}`);
      return `before_marker=503 ledger_fence_authority_missing; after_marker ${outcome(after)}; s3_batch_record=committed; sql_ingest_batches=0`;
    },
  },
  {
    id: "canonical.objects", title: "b. canonical manifest and chunks written to the object store", leg: "selfhost",
    async run({ stack }) {
      const parts: string[] = [];
      for (const [t, f] of [[TENANT_A, FIXTURES.http], [TENANT_B, FIXTURES.s3]] as const) {
        const c = await canonical(stack, t, f);
        must(c.manifest, `${f.originId}: no manifest.json among ${c.keys.length} object(s) for the session`);
        must(c.manifest.raw.chunks.length >= 1, `${f.originId}: the manifest names no chunk`);
        // Every chunk the manifest names, at the key the reader derives for it, is stored and sealed.
        const prefix = c.manifestKey!.slice(0, c.manifestKey!.indexOf("/v1/"));
        const named = chunkKeys(c.manifest as never, { prefix }).map((k) => String(k.key));
        for (const key of named) {
          must(c.keys.includes(key), `${f.originId}: the manifest names ${key.split("/").slice(-2).join("/")}, which is not stored`);
          const raw = await readAll(await stack.store(CANONICAL_BUCKET).get(objectKey(key)));
          must(raw.length > 0 && !Buffer.from(raw).toString("latin1").includes(f.marker), `${f.originId}: chunk ${key.split("/").pop()} is empty or not sealed (marker readable as plain bytes)`);
        }
        parts.push(`${f.originId}: manifest rev ${c.manifest.revision}, all ${named.length} named chunk(s) stored and sealed`);
      }
      return parts.join("; ");
    },
  },
  {
    id: "index.directory", title: "c. the consumer indexes it: session_directory and search_index rows", leg: "selfhost",
    async run({ stack }) {
      const col = stack.sql("SELECT column_name FROM information_schema.columns WHERE table_schema = 'search_index' AND table_name = 'transcript_events' AND column_name IN ('session_id', 'org_id')").map((r) => r[0]);
      must(col.includes("session_id") && col.includes("org_id"), `search_index.transcript_events has no org_id/session_id columns (${col.join(",")})`);
      return until<string>(240_000, 3_000, async () => {
        const counts = [[TENANT_A, FIXTURES.http], [TENANT_B, FIXTURES.s3]].map(([t, f]) => {
          const tt = t as Tenant, ff = f as Fixture;
          const dir = stack.sql(`SELECT count(*) FROM sessions.session_directory WHERE org_id = '${tt.org}' AND session_id = '${ff.sessionId}'`)[0]?.[0];
          const ev = stack.sql(`SELECT count(*) FROM search_index.transcript_events WHERE org_id = '${tt.org}' AND session_id = '${ff.sessionId}'`)[0]?.[0];
          return { name: ff.originId, dir: Number(dir), ev: Number(ev) };
        });
        const text = counts.map((c) => `${c.name}: directory=${c.dir} search_events=${c.ev}`).join("; ");
        return counts.every((c) => c.dir === 1 && c.ev >= 2) ? { done: text } : { last: text };
      });
    },
  },
  {
    id: "search", title: "d. search returns it (and only to its tenant)", leg: "selfhost",
    async run({ stack }) {
      const a = await call(stack.readUrl, `/v1/events?q=${FIXTURES.http.marker}&limit=20&${ws(TENANT_A)}`, { token: stack.tokens.a });
      must(a.status === 200 && hasEvent(a, FIXTURES.http.marker), `A search: ${a.status} ${a.text.slice(0, 160)}`);
      const b = await call(stack.readUrl, `/v1/events?q=${FIXTURES.s3.marker}&limit=20&${ws(TENANT_B)}`, { token: stack.tokens.b });
      must(b.status === 200 && hasEvent(b, FIXTURES.s3.marker), `B search (S3-ledger session): ${b.status} ${b.text.slice(0, 160)}`);
      const miss = await call(stack.readUrl, `/v1/events?q=${FIXTURES.http.marker}zz&limit=20&${ws(TENANT_A)}`, { token: stack.tokens.a });
      must(miss.status === 200 && !hasEvent(miss, FIXTURES.http.marker), `miss: ${miss.status}`);
      const cross = await call(stack.readUrl, `/v1/events?q=${FIXTURES.http.marker}&limit=20&${ws(TENANT_B)}`, { token: stack.tokens.b });
      must(cross.status === 200 && !hasEvent(cross, FIXTURES.http.marker), `B found A's marker: ${cross.status}`);
      return "hit(http)=true hit(s3)=true miss=empty cross_tenant=empty";
    },
  },
  {
    id: "read.api", title: "f. the read API serves the list and the session's events", leg: "selfhost",
    async run({ stack }) {
      const anon = await call(stack.readUrl, `/v1/sessions?${ws(TENANT_A)}`);
      must(anon.status === 401, `anonymous list: ${anon.status}`);
      const list = await call(stack.readUrl, `/v1/sessions?${ws(TENANT_A)}`, { token: stack.tokens.a });
      must(list.status === 200 && listed(list, FIXTURES.http.sessionId), `list: ${list.status} ${list.text.slice(0, 160)}`);
      const events = await until<{ status: number; json: any; text: string }>(120_000, 3_000, async () => {
        const r = await call(stack.readUrl, `/v1/sessions/${FIXTURES.http.sessionId}/events?source=${SOURCE}&${ws(TENANT_A)}`, { token: stack.tokens.a });
        return r.status === 200 && hasEvent(r, FIXTURES.http.marker) ? { done: r } : { last: `${r.status} ${r.json?.error?.reason ?? r.text.slice(0, 120)}` };
      });
      const n = (events.json?.events ?? []).length;
      must(n >= 2, `events: ${n}`);
      // The stored records, for the user who uploaded them: what a session is continued from on another computer.
      const path = `/v1/sessions/${FIXTURES.http.sessionId}/records?source=${SOURCE}`;
      const records = await call(stack.readUrl, `${path}&${ws(TENANT_A)}`, { token: stack.tokens.a });
      const stored = (records.json?.records ?? []) as Array<{ kind: string; payload?: { text?: string } }>;
      must(records.status === 200 && records.json.nextCursor === null && stored.some((r) => r.kind === "session_event" && r.payload?.text?.includes(FIXTURES.http.marker)),
        `records: ${records.status} ${records.text.slice(0, 160)}`);
      const other = await call(stack.readUrl, `${path}&${ws(TENANT_B)}`, { token: stack.tokens.b });
      must(other.status === 404 && !other.text.includes(FIXTURES.http.marker), `another tenant's records: ${other.status}`);
      return `anonymous=401 list=200 (session listed) events=200 (${n} events, marker present) records=200 (${stored.length} stored) other_tenant=404`;
    },
  },
  {
    id: "read.live", title: "f. a new session streams live, and each upload reaches an open viewer without a reload", leg: "selfhost",
    async run({ stack }) {
      const path = `/v1/sessions/${FIXTURES.live.sessionId}/live?source=${SOURCE}`;
      const open = (t: Tenant, token: string | null, cursor?: string) => fetch(`${stack.readUrl}${path}&${ws(t)}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`,
        { headers: token ? { authorization: `Bearer ${token}` } : {}, signal: AbortSignal.timeout(60_000) });
      const send = async (opts: { batch: string; next?: number }) => {
        const body = await deliveryBatch(TENANT_A, FIXTURES.live, { revision: 1, ...opts });
        const sent = performance.now();
        const r = await call(stack.ingestUrl, "/v1/delivery/batches", { token: stack.tokens.a, body });
        must(r.status === 200, `upload ${opts.batch}: ${r.status} ${r.text.slice(0, 160)}`);
        return { sent, acked: performance.now() };
      };
      // A session the pipeline has never seen: readable from ingest's hint, long before the one-minute scan.
      const first = await send({ batch: "live-first" });
      let res!: Response;
      await until<true>(20_000, 25, async () => {
        res = await open(TENANT_A, stack.tokens.a);
        return res.status === 200 ? { done: true } : { last: `${res.status} ${(await res.text()).slice(0, 120)}` };
      });
      const newSessionMs = Math.round(performance.now() - first.acked);
      for (const [who, r, want] of [["anonymous", await open(TENANT_A, null), [401]], ["another tenant", await open(TENANT_B, stack.tokens.b), [404]]] as const) {
        must((want as readonly number[]).includes(r.status), `${who}: ${r.status}`);
        await r.body?.cancel();
      }

      const UPLOADS = 20;
      const seen = new Map<string, number>();
      let cursor: string | undefined, complete: boolean | undefined, renewals = 0, done = false, broke = "";
      const reader = (async () => {
        while (!done) {
          for await (const f of sse(res)) {
            if (f.event === "ready") complete ??= f.data.complete;
            else if (f.event === "events") {
              for (const e of f.data.events) if (!seen.has(String(e.content))) seen.set(String(e.content), f.at);
              cursor = f.data.cursor ?? cursor;
            } else if (f.event === "end" && f.data.reason === "renew") cursor = f.data.cursor;
            else { broke = `${f.event} ${f.data.reason}`; return; }
            if (done) return;
          }
          if (done) return;
          renewals++;
          res = await open(TENANT_A, stack.tokens.a, cursor);
          if (res.status !== 200) { broke = `reconnect ${res.status}`; return; }
        }
      })();
      const text = (n: number) => `${FIXTURES.live.marker} live ${n}`;
      const fromSend: number[] = [], fromAck: number[] = [];
      for (let n = 1; n <= UPLOADS; n++) {
        const { sent, acked } = await send({ batch: `live-${n}`, next: n });
        const at = await until<number>(15_000, 5, async () => {
          must(!broke, `the stream ended: ${broke}`);
          const t = seen.get(text(n));
          return t === undefined ? { last: `upload ${n} has not arrived` } : { done: t };
        });
        fromSend.push(at - sent); fromAck.push(Math.max(0, at - acked));
      }
      done = true;
      await res.body?.cancel().catch(() => {});
      await Promise.race([reader.catch(() => {}), sleep(2_000)]);
      must(complete === true && seen.has(`${FIXTURES.live.marker} assistant answer`), `the opening frames did not carry the whole new session (complete=${complete})`);
      // What the stream showed is what an ordinary read returns once it is indexed.
      const events = await until<any[]>(120_000, 1_000, async () => {
        const r = await call(stack.readUrl, `/v1/sessions/${FIXTURES.live.sessionId}/events?source=${SOURCE}&limit=200&${ws(TENANT_A)}`, { token: stack.tokens.a });
        return r.status === 200 && hasEvent(r, text(UPLOADS)) ? { done: r.json.events } : { last: `${r.status}` };
      });
      const read = new Set(events.map((e) => String(e.content)));
      const missing = [...read].filter((c) => c.startsWith(FIXTURES.live.marker) && !seen.has(c));
      must(missing.length === 0, `${missing.length} event(s) in the ordinary read never reached the stream`);
      fromSend.sort((a, b) => a - b); fromAck.sort((a, b) => a - b);
      must(pct(fromSend, 0.5) < 5_000, `median upload to viewer ${pct(fromSend, 0.5)}ms`);
      return `new session live ${newSessionMs}ms after its first upload; ${UPLOADS} uploads, sent to seen p50=${pct(fromSend, 0.5)}ms p95=${pct(fromSend, 0.95)}ms max=${pct(fromSend, 1)}ms; `
        + `stored to seen p50=${pct(fromAck, 0.5)}ms p95=${pct(fromAck, 0.95)}ms; renewals=${renewals}; anonymous=401 other_tenant=404`;
    },
  },
  {
    id: "read.summary", title: "f. the read API serves the summary route (its brief content is model-only, so empty here)", leg: "selfhost",
    async run({ stack }) {
      // GET /v1/sessions/:id/summary serves session-brief output, which only the model worker produces, and this
      // lane makes no model calls. What it proves is the route's contract for a session with no brief yet: served,
      // tenant-scoped, and an explicit `empty` (never a 5xx, never another tenant's). The extractive summary
      // content itself is proven by summary.extractive.
      const path = `/v1/sessions/${FIXTURES.http.sessionId}/summary?source=${SOURCE}`;
      const anon = await call(stack.readUrl, `${path}&${ws(TENANT_A)}`);
      must(anon.status === 401, `anonymous summary: ${anon.status}`);
      const r = await call(stack.readUrl, `${path}&${ws(TENANT_A)}`, { token: stack.tokens.a });
      must(r.status === 200 && r.json?.summary?.status === "empty" && r.json.summary.kind === "short", `summary: ${r.status} ${r.text.slice(0, 200)}`);
      const wrongKind = await call(stack.readUrl, `${path}&kind=long&${ws(TENANT_A)}`, { token: stack.tokens.a });
      must(wrongKind.status === 501, `kind=long: ${wrongKind.status}`);
      return "anonymous=401; 200 {status: empty, kind: short} (no brief: session-brief is model-only and off in this lane); kind=long=501";
    },
  },
  {
    id: "controls.sql", title: "g. controls on the SQL ledger: equal revision stale, disable, re-upload not admitted", leg: "selfhost",
    async run({ stack }) {
      const f = FIXTURES.http;
      const before = (await canonical(stack, TENANT_A, f)).manifest?.revision;
      const stale = await upload(stack, "sql", stack.tokens.a, await deliveryBatch(TENANT_A, f, { batch: "2", revision: 1 }));
      must(notWritten(stale), `equal-revision re-send was written: ${outcome(stale)}`);
      const account = await deliveryAccount({ orgId: TENANT_A.org, workspaceId: TENANT_A.workspace });
      const disable = await call(stack.ingestUrl, "/v1/delivery/sessions/selection", { token: stack.tokens.a, body: { account_id: account, origin_id: f.originId, sessions: [{ source: SOURCE, session_id: f.sessionId }], enabled: false } });
      must(disable.status === 200, `disable: ${disable.status} ${disable.text.slice(0, 160)}`);
      const again = await upload(stack, "sql", stack.tokens.a, await deliveryBatch(TENANT_A, f, { batch: "3", revision: 2 }));
      must(notWritten(again) && Number(again.line?.deleted) >= 1, `re-upload after disable: ${outcome(again)}`);
      const after = (await canonical(stack, TENANT_A, f)).manifest?.revision;
      must(after === before, `manifest revision moved: ${before} -> ${after}`);
      const list = await call(stack.readUrl, `/v1/sessions?${ws(TENANT_A)}`, { token: stack.tokens.a });
      must(list.status === 200 && !listed(list, f.sessionId), "the disabled session is still listed");
      const reset = await call(stack.ingestUrl, "/v1/delivery/sessions/reset", { token: stack.tokens.a, body: { account_id: account, request_id: "e2e-reset-sql", confirmation: "DELETE ALL SESSIONS" } });
      must(reset.status === 501, `self-host reset route: ${reset.status}`);
      return `stale: ${outcome(stale)}; disable=200; re-upload: ${outcome(again)}; manifest rev ${before} unchanged; unlisted; reset=501 (not served on self-host: proven on the S3 ledger in controls.s3)`;
    },
  },
  {
    id: "backlog.drain", title: "i. the backlog drain over a buffered stage", leg: "selfhost",
    async run({ stack }) {
      // Self-contained on a fresh stack. In the full run this precedes controls.s3, whose user-wide reset
      // deliberately makes older buffered stages ineligible; do not replace that fence with a test override.
      const f = FIXTURES.buffered, store = stack.store(CANONICAL_BUCKET), tenant = ledgerTenant(TENANT_B);
      const io = s3LedgerObjects(store, KEY_ROOT), keys = s3LedgerKeys(KEY_ROOT, tenant);
      const received = new Date(STARTED_MS).toISOString();
      const { batch: { records } } = await deliveryBatch(TENANT_B, f, { batch: "drain-1", revision: 1 });
      const group: Group = {
        source: SOURCE, sessionId: f.sessionId,
        lines: records.map((r) => JSON.stringify({ kind: r.kind, origin_id: r.origin_id, record_id: r.record_id,
          revision: String(r.revision), operation: r.operation, received_at: received, payload: servicePayload(r) })),
        meta: records.map((r) => [r.revision_id, sha(JSON.stringify(r)), SOURCE, f.sessionId]),
      };
      const previousFence = await io.readFence(keys.fence);
      await io.editFence(keys.fence, (fence) => ({ next: previousFence.state === "present" || fence.version > 0 ? null : fence, result: undefined }));
      const read = await io.readFence(keys.fence);
      must(read.state === "present", "buffered fixture has no current S3 fence");
      if (previousFence.state === "present") must(read.fence.version === previousFence.fence.version
        && read.version.eTag === previousFence.version.eTag && read.version.version === previousFence.version.version,
      "buffered fixture changed an existing fence");
      const fence = read.fence, sessionHash = sessionKeyHash(SOURCE, f.sessionId);
      const putJson = (key: string, value: unknown) => store.put(objectKey(key), new TextEncoder().encode(JSON.stringify(value)));
      await putJson(orgFenceAuthorityKey(KEY_ROOT, TENANT_B.org), { ...FENCE_AUTHORITY, orgId: TENANT_B.org });
      const prepared = prepareBufferedStage(KEY_ROOT, {
        claim_token: "00000000-0000-4000-8000-000000000001", batch_digest: sha("e2e-buffered-drain-batch"),
        received_at: received, org_id: tenant.orgId, workspace_id: tenant.workspaceId, origin_id: f.originId, user_id: tenant.userId,
      }, [group], [records.map((_, i) => i)]);
      await putBufferedStage(store, prepared);
      // Synthetic accepted-export boundary; this does not prove SQL's acceptance/export job.
      await putJson(prepared.spec.key + ACCEPTED_SUFFIX, {
        v: 2, kind: "buffered-accepted", stage_sha256: prepared.spec.sha256, live: true, kept: [records.map((_, i) => i)],
        fence: { instance: fence.instance, resets: fence.resets, resetsCompleted: fence.resetsCompleted,
          epochs: { [sessionHash]: fenceEpoch(fence, f.originId, sessionHash) } },
      });
      await putJson(acceptedCompleteKey(KEY_ROOT, TENANT_B.org), {
        v: 1, kind: "buffered-accepted-complete", stages: 1, completedAtMs: STARTED_MS,
      });
      const options = { store, keyRoot: KEY_ROOT, orgs: [TENANT_B.org], dryRun: false,
        decompress: (b: Uint8Array) => new Uint8Array(zstdDecompressSync(b, { maxOutputLength: BUFFER_STAGE_MAX_BYTES })), sleep: async () => {} };
      const drained = await drainBufferedBatches(options);
      must(drained.stopped === "complete" && drained.objects.drained === 1 && drained.sessions_written === 1
        && drained.lines.candidate === records.length && drained.lines.written === records.length
        && drained.orgs_without_authority === 0 && Object.keys(drained.write_failures).length === 0,
      `buffered drain: ${JSON.stringify(drained)}`);
      const marker = JSON.parse(Buffer.from(await readAll(await store.get(objectKey(prepared.spec.key + DRAINED_SUFFIX)))).toString("utf8"));
      must(marker.kind === "buffered-drained" && marker.outcome === "drained" && marker.staged_sha256 === prepared.spec.sha256,
        "drained marker does not attest this staged object's digest");
      const owner = JSON.parse(Buffer.from(await readAll(await store.get(objectKey(keys.owner(f.originId, SOURCE, f.sessionId))))).toString("utf8"));
      must(owner.originId === f.originId && owner.source === SOURCE && owner.sessionId === f.sessionId, "wrong buffered ownership stub");
      for (const r of records) {
        const entry = (await io.readIndex(keys.revisions(f.originId, r.record_id)))?.doc.records[r.record_id];
        must(entry && entry[0] === r.revision && entry[1] === r.revision_id && entry[2] === sha(JSON.stringify(r)), "missing or incorrect buffered revision index entry");
      }
      const c = await canonical(stack, TENANT_B, f);
      must(c.manifest && c.manifest.raw.chunks.length > 0, "buffered drain wrote no canonical manifest/chunks");
      const prefix = c.manifestKey!.slice(0, c.manifestKey!.indexOf("/v1/"));
      const named = chunkKeys(c.manifest as never, { prefix }).map((k) => String(k.key));
      for (const key of named) {
        must(c.keys.includes(key) && (await store.head(objectKey(key))) !== undefined, "a buffered canonical chunk is missing");
        const raw = await readAll(await store.get(objectKey(key)));
        must(raw.length > 0 && !Buffer.from(raw).toString("latin1").includes(f.marker), "a buffered canonical chunk is empty or not sealed");
      }
      await until(240_000, 1000, async () => {
        const r = await call(stack.readUrl, `/v1/sessions/${f.sessionId}/events?source=${SOURCE}&${ws(TENANT_B)}`, { token: stack.tokens.b });
        return r.status === 200 && hasEvent(r, f.marker) ? { done: true } : { last: `buffered events: ${r.status}, fixture marker present=${hasEvent(r, f.marker)}` };
      });
      const again = await drainBufferedBatches(options);
      const after = await canonical(stack, TENANT_B, f);
      must(again.objects.already_drained === 1 && again.objects.drained === 0 && again.lines.written === 0
        && after.manifest?.revision === c.manifest.revision, `buffered rerun was not a no-op: ${JSON.stringify(again)}`);
      return `buffered stage -> ${records.length} canonical records; digest-bound drained marker, ownership and revision indexes; all ${named.length} manifest chunk(s) stored; consumer/read API marker visible; rerun already_drained=1 with unchanged manifest`;
    },
  },
  {
    id: "controls.s3", title: "g. controls on the S3 ledger: equal revision stale, disable, reset, re-uploads not admitted", leg: "selfhost",
    async run({ stack }) {
      // Self-host under INGEST_LEDGER=s3 serves no selection or reset route (selfhost-config.ts refuses session
      // selection; reset is never routed on self-host), so the controls are applied through ledger-s3.ts itself,
      // against the same bucket and key root the ingest uses. The HTTP upload path proves their effect.
      const tenant = ledgerTenant(TENANT_B);
      const ledger = s3Ledger(stack.store(CANONICAL_BUCKET), KEY_ROOT, { acceptanceMode: "canonical" });
      const lines: string[] = [];
      const stale = await upload(stack, "s3", stack.tokens.b, await deliveryBatch(TENANT_B, FIXTURES.s3, { batch: "2", revision: 1 }));
      must(notWritten(stale), `equal-revision re-send was written: ${outcome(stale)}`);
      lines.push(`stale: ${outcome(stale)}`);
      await ledger.setSessionUploads({ tenant, originId: FIXTURES.s3.originId, sessions: [[SOURCE, FIXTURES.s3.sessionId]], enabled: false });
      const disabled = await upload(stack, "s3", stack.tokens.b, await deliveryBatch(TENANT_B, FIXTURES.s3, { batch: "3", revision: 2 }));
      must(notWritten(disabled) && Number(disabled.line?.deleted) >= 1, `re-upload after disable: ${outcome(disabled)}`);
      lines.push(`after disable: ${outcome(disabled)}`);
      const second = await upload(stack, "s3", stack.tokens.b, await deliveryBatch(TENANT_B, FIXTURES.s3Second, { batch: "s2-1", revision: 1 }));
      must(admitted(second), `a second session before the reset: ${outcome(second)}`);
      const tombstoned = await ledger.resetUploadedSessions(tenant, "e2e-reset-s3");
      must(tombstoned >= 1, `reset tombstoned ${tombstoned} session(s)`);
      const replay = await ledger.resetUploadedSessions(tenant, "e2e-reset-s3");
      must(replay === tombstoned, `a replayed reset answered ${replay}, not its first count ${tombstoned}`);
      const afterReset = await upload(stack, "s3", stack.tokens.b, await deliveryBatch(TENANT_B, FIXTURES.s3Second, { batch: "s2-2", revision: 2 }));
      must(notWritten(afterReset), `re-upload of a reset session: ${outcome(afterReset)}`);
      const fresh = await upload(stack, "s3", stack.tokens.b, await deliveryBatch(TENANT_B, FIXTURES.s3AfterReset, { batch: "s3-1", revision: 1 }));
      must(admitted(fresh), `a new session after the reset: ${outcome(fresh)}`);
      lines.push(`reset tombstoned ${tombstoned} (replay=${replay}); reset session re-upload: ${outcome(afterReset)}; new session: admitted`);
      return lines.join("; ");
    },
  },
  {
    id: "rearm.sweeper", title: "h. a commit a disable reached writes a re-arm marker, and the sweeper erases the session", leg: "selfhost",
    async run({ stack }) {
      const f = FIXTURES.s3Rearm;
      const tenant = ledgerTenant(TENANT_B);
      const store = stack.store(CANONICAL_BUCKET);
      // 1. The session is admitted over HTTP: its canonical objects are written.
      const up = await upload(stack, "s3", stack.tokens.b, await deliveryBatch(TENANT_B, f, { batch: "rearm-1", revision: 1 }));
      must(admitted(up), `upload: ${outcome(up)}`);
      const before = await canonical(stack, TENANT_B, f);
      must(before.manifest && before.keys.length >= 2, `canonical objects before: ${before.keys.length}`);
      // 2. A batch claimed before a disable and committed after it (the race the marker exists for), through the
      //    real ledger: the commit writes the marker.
      const ledger = s3Ledger(store, KEY_ROOT, { acceptanceMode: "canonical" });
      const recordId = sha(`${f.originId}:rearm-record`);
      const records = [{ source: SOURCE, sessionId: f.sessionId, recordId, revisionId: `${recordId}:r2`, revision: 2, digest: sha(`${recordId}:2`) }];
      const sessions: [string, string][] = [[SOURCE, f.sessionId]];
      const input = { tenant, originId: f.originId, batchId: "e2e-rearm-batch", batchDigest: sha("e2e-rearm-batch"), receiptId: `rhr_${sha("e2e-rearm-receipt")}`, sessions, records };
      const claim = await ledger.claim(input);
      must(claim.kind === "claimed" || claim.kind === "resume", `claim: ${claim.kind}`);
      await ledger.setSessionUploads({ tenant, originId: f.originId, sessions, enabled: false });
      const commit = await ledger.commit({ ...input, claimToken: (claim as { claimToken: string }).claimToken, machineId: liveMachineId(tenant.workspaceId, f.originId, tenant.userId) });
      must((commit as { rearmed?: number }).rearmed === 1, `commit: ${JSON.stringify(commit)}`);
      const marker = s3LedgerKeys(KEY_ROOT, tenant).rearm(f.originId, SOURCE, f.sessionId);
      must(await store.head(objectKey(marker)), "no re-arm marker after the fenced commit");
      // 3. The sweeper, as rearm-sweeper-main.ts runs it: the S3 eraser over the same bucket, scoped to the org. Its
      //    clock is set past the skew window, as for anything written moments ago.
      const eraser = createS3Eraser({
        bucket: CANONICAL_BUCKET, region: "us-east-1", endpoint: stack.urls.minio,
        credentials: { accessKeyId: stack.env.E2E_MINIO_USER!, secretAccessKey: stack.env.E2E_MINIO_PASSWORD! },
      });
      const later = () => Date.now() + 10 * 60_000;
      const pass = await sweepRearmMarkers({ store, eraser }, { keyRoot: KEY_ROOT, bucket: CANONICAL_BUCKET, orgs: [TENANT_B.org], now: later });
      must(pass.counts.erased === 1 && pass.counts.failed === 0 && pass.counts.versions > 0, `sweep: ${JSON.stringify(pass.counts)} failures=${JSON.stringify(pass.failures)}`);
      const after = await canonical(stack, TENANT_B, f);
      must(after.keys.length === 0, `${after.keys.length} canonical object(s) left for the session`);
      const others = await canonical(stack, TENANT_B, FIXTURES.s3AfterReset);
      must(others.manifest, "the sweep erased another session's canonical objects");
      const again = await sweepRearmMarkers({ store, eraser }, { keyRoot: KEY_ROOT, bucket: CANONICAL_BUCKET, orgs: [TENANT_B.org], now: later });
      must(again.counts.alreadyDone >= 1 && again.counts.erased === 0, `second sweep: ${JSON.stringify(again.counts)}`);
      return `admitted, then claim/disable/commit rearmed=1; sweep erased 1 session (${pass.counts.versions} versions), ${before.keys.length} -> 0 objects, other sessions intact; second sweep alreadyDone=${again.counts.alreadyDone}`;
    },
  },
  {
    id: "upload.courier", title: "a. upload over the AlleyOop courier path: chunks and a validated manifest", leg: "hoop",
    async run({ stack }) {
      // The real courier (src/alleyoop/courier.ts runCourierOnce) over a Concourse history.db built here from a
      // fixed fixture, with a token minted from this run's own key, exactly as the local stack's courier.
      const dir = mkdtempSync(join(tmpdir(), "rh-pipe-courier-"));
      try {
        const raw = join(dir, "session.jsonl");
        writeFileSync(raw, courierTranscript());
        const { DatabaseSync } = await import("node:sqlite");
        const db = new DatabaseSync(join(dir, "history.db"));
        db.exec("CREATE TABLE sessions (session_id TEXT, source TEXT, raw_path TEXT, first_activity_ms INTEGER, last_activity_ms INTEGER, cwd TEXT, agent_version TEXT)");
        db.prepare("INSERT INTO sessions VALUES (?, ?, ?, ?, ?, ?, ?)").run(COURIER_SESSION.sessionId, SOURCE, raw, STARTED_MS, STARTED_MS + 15_000, "/e2e/courier", null);
        db.close();
        const token = mintToken(stack.keys, { issuer: "https://96bulls.e2e", audience: "relayhistory", orgId: HOOP_TENANT.orgId, workspaceId: HOOP_TENANT.workspaceId, userId: HOOP_TENANT.userId, machineId: HOOP_TENANT.machineId, ttlSeconds: 900 });
        const result = await runCourierOnce({
          dbPath: join(dir, "history.db"), statePath: join(dir, "courier.json"), ingestUrl: stack.urls.alleyoop, token: fixedBearerToken(token),
          orgId: HOOP_TENANT.orgId, workspaceId: HOOP_TENANT.workspaceId, userId: HOOP_TENANT.userId, machineId: HOOP_TENANT.machineId,
          machineBound: true, closeAfterMinutes: 30, startMode: "all",
        });
        must(result.uploaded >= 1 && result.chunks >= 1, `courier: sessions=${result.sessions} uploaded=${result.uploaded} chunks=${result.chunks}`);
        const mKey = manifestKey({ workspaceId: HOOP_TENANT.workspaceId, machineId: HOOP_TENANT.machineId, harness: SOURCE, sessionId: COURIER_SESSION.sessionId, startDate: new Date(STARTED_MS).toISOString().slice(0, 10) });
        const keys = await listAll(stack.store(HOOP_BUCKET), mKey.replace(/\/manifest\.json$/u, ""));
        must(keys.includes(mKey) && keys.some((k) => k.includes("/raw/")), `locker objects under the session prefix: ${keys.length}`);
        return `courier uploaded ${result.uploaded} session(s), ${result.chunks} chunk(s); manifest and ${keys.filter((k) => k.includes("/raw/")).length} raw chunk object(s) in the Locker`;
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    },
  },
  {
    id: "index.hoop", title: "c. the indexer writes session_index and session_index_ext; the referee classifies", leg: "hoop",
    async run({ stack, state }) {
      return until<string>(180_000, 3_000, async () => {
        const row = stack.sql(`SELECT i.state, e.session_uuid::text, e.session_uuid_source FROM sessions.session_index i JOIN sessions.session_index_ext e USING (org_id, workspace_id, harness, session_id, machine_id) WHERE i.org_id = '${HOOP_TENANT.orgId}' AND i.session_id = '${COURIER_SESSION.sessionId}'`)[0];
        if (!row) return { last: "no session_index row" };
        const [st, uuid, src] = row;
        if (st === "unknown") return { last: `indexed (${uuid}) but not classified yet` };
        // The fixture is a finished session: the referee classifies it done, deterministically.
        if (st !== "done") throw new Failed(`the referee classified the fixture ${st}, not done`);
        state.courierSessionUuid = uuid;
        return { done: `session_index state=${st}; session_index_ext uuid=${uuid} (${src})` };
      });
    },
  },
  {
    id: "summary.extractive", title: "e. the summary worker writes extractive summary objects and their pointers", leg: "hoop",
    async run({ stack, state }) {
      const uuid = state.courierSessionUuid;
      must(uuid, "no session uuid: index.hoop did not pass");
      const pointers = await until<string[][]>(180_000, 3_000, async () => {
        const rows = stack.sql(`SELECT kind, status, object_key, object_sha256, workspace_id, revision FROM sessions.session_summaries WHERE session_uuid = '${uuid}'::uuid ORDER BY kind`);
        return rows.length === 2 && rows.every((r) => r[1] === "ready") ? { done: rows } : { last: rows.map((r) => `${r[0]}=${r[1]}`).join(",") || "no pointers" };
      });
      const keyring = await masterKeyring(parseMasterKeys(stack.summaryMasterKeys));
      const store = stack.store(HOOP_BUCKET);
      const parts: string[] = [];
      for (const [kind, , key, sha, workspaceId, revision] of pointers) {
        const rec = await readSummaryObject({ store, keyring, ids: { orgId: HOOP_TENANT.orgId, workspaceId: workspaceId! }, key: key!, sha256: sha!, kind: kind as "short" | "long", revision: Number(revision) });
        must(rec?.status === "ready" && rec.summary && rec.summary.length > 0, `${kind}: object did not decrypt to a ready summary`);
        must(rec.model === "extractive/v1", `${kind}: built by ${rec.model}, not the extractive summariser`);
        const plain = Buffer.from(await readAll(await store.get(objectKey(key!)))).toString("utf8");
        must(!plain.includes(rec.summary.slice(0, 24)), `${kind}: the stored object is not encrypted`);
        parts.push(`${kind}: ${key!.split("/").slice(-2).join("/")} (${rec.summary.length} chars, extractive/v1, encrypted)`);
      }
      return `pointers=2 ready; ${parts.join("; ")}`;
    },
  },
];

export const STEP_IDS = STEPS.map((s) => s.id);

/** The services a selection of steps needs (compose starts their dependencies). */
export function servicesFor(steps: readonly Step[]): string[] {
  const legs = new Set(steps.map((s) => s.leg));
  return [...new Set([...(legs.has("selfhost") ? SELFHOST_SERVICES : []), ...(legs.has("hoop") ? HOOP_SERVICES : []),
    ...steps.flatMap((s) => s.services ?? [])])];
}

export async function runSteps(ctx: Ctx, steps: readonly Step[], log: (r: StepResult) => void): Promise<StepResult[]> {
  const results: StepResult[] = [];
  for (const step of steps) {
    const started = Date.now();
    let r: StepResult;
    try {
      r = { id: step.id, title: step.title, result: "PASS", detail: await step.run(ctx), ms: 0 };
    } catch (error) {
      r = error instanceof Skipped
        ? { id: step.id, title: step.title, result: "SKIP", detail: error.message, ms: 0 }
        : { id: step.id, title: step.title, result: "FAIL", detail: error instanceof Failed ? error.message : `unexpected: ${(error as Error).message}`, ms: 0 };
    }
    r.ms = Date.now() - started;
    results.push(r);
    log(r);
  }
  return results;
}
