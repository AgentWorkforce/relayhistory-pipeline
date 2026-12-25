/** The marker-carried admission stop (marker-stop.ts): stop_at from the live flag's deployment and each scoped org's
 * own marker, read as the Worker reads it, and the after-read check that the stop held. Every refusal is a fixed code. */
import { afterEach, describe, expect, test } from "bun:test";
import { objectKey, type ObjectStore } from "../../shared/vendor.ts";
import { orgMarkerDoc } from "../fence-authority-marker.ts";
import { fenceAuthorityKey, orgFenceAuthorityKey } from "../ledger-s3.ts";
import { httpAdmissionStoppedByMarker } from "../http-admission-stop.ts";
import { checkMarkerStopHeld, MARKER_STOP_FUTURE_SKEW_MS, MARKER_STOP_MAX_BYTES, markerStopBoundary, readMarkerForStop,
  type LiveMarkerStop, type MarkerRead } from "../marker-stop.ts";
import { readLiveStop } from "../admission-stop.ts";
import { scratchStore } from "./support.ts";

const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));
const ROOT = "96bulls", A = "org-a", B = "org-b";
const NOW = Date.parse("2026-12-25T06:00:00.000Z");

function code(f: () => unknown): string | null {
  try { f(); return null; } catch (e) { return (e as { code?: string }).code ?? "thrown"; }
}
async function acode(f: () => Promise<unknown>): Promise<string | null> {
  try { await f(); return null; } catch (e) { return (e as { code?: string }).code ?? "thrown"; }
}
function store() { const s = scratchStore(); cleanups.push(s.done); return s.store; }
const put = (s: ObjectStore, key: string, body: string | Uint8Array) =>
  s.put(objectKey(key), typeof body === "string" ? new TextEncoder().encode(body) : body);

const LIVE: LiveMarkerStop = { deploymentId: "d1", versionId: "v1", createdOn: "2026-12-24T10:00:00.000Z", stoppedByMarker: "true" };
const CREATED = Date.parse(LIVE.createdOn!);
const m = (over: Partial<Extract<MarkerRead, { present: true }>> = {}): MarkerRead =>
  ({ present: true, valid: true, writtenAtMs: CREATED - 5000, lastModifiedMs: CREATED - 4000, version: "ver1", eTag: "e1", ...over });

describe("readMarkerForStop: the Worker's own read, plus the S3 identity", () => {
  test("agrees with the Worker's stop decision on every shape", async () => {
    const s = store();
    await put(s, orgFenceAuthorityKey(ROOT, A), JSON.stringify(orgMarkerDoc(A, 1234)));
    await put(s, orgFenceAuthorityKey(ROOT, B), JSON.stringify(orgMarkerDoc("someone-else", 1234)));   // wrong org
    await put(s, orgFenceAuthorityKey(ROOT, "bad-json"), "{");
    await put(s, orgFenceAuthorityKey(ROOT, "big"), "x".repeat(MARKER_STOP_MAX_BYTES + 1));
    await put(s, orgFenceAuthorityKey(ROOT, "partial"), JSON.stringify({ ...orgMarkerDoc("partial", 1), rearmSweeper: "off" }));
    await put(s, fenceAuthorityKey(ROOT), JSON.stringify({ v: 1, stop: "all", writtenAtMs: 1 }));    // .stop.json is not a per-org stop
    for (const org of [A, B, "bad-json", "big", "partial", "absent"]) {
      const r = await readMarkerForStop(s, ROOT, org);
      const worker = await httpAdmissionStoppedByMarker(s, ROOT, org);
      expect(r.present && r.valid).toBe(worker);
    }
    const a = await readMarkerForStop(s, ROOT, A);
    expect(a).toMatchObject({ present: true, valid: true, writtenAtMs: 1234 });
    if (a.present) expect(a.lastModifiedMs).toBeGreaterThan(0);
    expect(await readMarkerForStop(s, ROOT, "absent")).toEqual({ present: false });
  });

  test("an org id the Worker would never stop refuses", async () => {
    for (const org of [".hidden", "a/b", "org a", "x".repeat(129)]) expect(await acode(() => readMarkerForStop(store(), ROOT, org))).toBe("backlog_ops_marker_stop_scope");
  });

  test("a store error other than not-found refuses, never reads as absent", async () => {
    const s = { getObject: async () => { throw Object.assign(new Error("boom"), { code: "transport" }); } } as unknown as ObjectStore;
    expect(await acode(() => readMarkerForStop(s, ROOT, A))).toBe("backlog_ops_marker_stop_read");
  });

  test("the result never carries the marker body", async () => {
    const s = store();
    await put(s, orgFenceAuthorityKey(ROOT, A), JSON.stringify(orgMarkerDoc(A, 99)));
    expect(JSON.stringify(await readMarkerForStop(s, ROOT, A))).not.toContain(A);
  });
});

describe("markerStopBoundary", () => {
  const scope = [A, B];
  const both = (a = m(), b = m()) => new Map<string, MarkerRead>([[A, a], [B, b]]);

  test("boundary = the latest evidence time over the scope; per-org evidence kept separately, in scope order", () => {
    expect(markerStopBoundary(LIVE, both(), scope, NOW)).toEqual({ boundaryMs: CREATED, orgEvidenceMs: [CREATED, CREATED] });
    expect(markerStopBoundary(LIVE, both(m({ lastModifiedMs: CREATED + 7000 })), scope, NOW)).toEqual({ boundaryMs: CREATED + 7000, orgEvidenceMs: [CREATED + 7000, CREATED] });
    expect(markerStopBoundary(LIVE, both(m(), m({ writtenAtMs: CREATED + 9000, lastModifiedMs: CREATED + 8000 })), scope, NOW))
      .toEqual({ boundaryMs: CREATED + 9000, orgEvidenceMs: [CREATED, CREATED + 9000] });
  });

  test("the flag must be exactly \"true\" on the live version", () => {
    for (const f of [null, "", "false", "TRUE", "true "]) expect(code(() => markerStopBoundary({ ...LIVE, stoppedByMarker: f }, both(), scope, NOW))).toBe("backlog_ops_marker_stop_flag");
  });

  test("the deployment's createdOn must be present, well formed and not in the future", () => {
    for (const c of [null, "", "yesterday", "2026-12-24"]) expect(code(() => markerStopBoundary({ ...LIVE, createdOn: c }, both(), scope, NOW))).toBe("backlog_ops_marker_stop_created");
    const future = new Date(NOW + MARKER_STOP_FUTURE_SKEW_MS + 1).toISOString();
    expect(code(() => markerStopBoundary({ ...LIVE, createdOn: future }, both(), scope, NOW))).toBe("backlog_ops_marker_stop_created");
  });

  test("the reads must cover the scope exactly", () => {
    expect(code(() => markerStopBoundary(LIVE, both(), [], NOW))).toBe("backlog_ops_marker_stop_scope");
    expect(code(() => markerStopBoundary(LIVE, both(), [A, A], NOW))).toBe("backlog_ops_marker_stop_scope");
    expect(code(() => markerStopBoundary(LIVE, new Map([[A, m()]]), scope, NOW))).toBe("backlog_ops_marker_stop_scope");
    expect(code(() => markerStopBoundary(LIVE, both(), [A], NOW))).toBe("backlog_ops_marker_stop_scope");
  });

  test("an absent or invalid marker refuses: the Worker would admit that org", () => {
    expect(code(() => markerStopBoundary(LIVE, both({ present: false }), scope, NOW))).toBe("backlog_ops_marker_stop_marker");
    expect(code(() => markerStopBoundary(LIVE, both(m({ valid: false, writtenAtMs: null })), scope, NOW))).toBe("backlog_ops_marker_stop_marker");
  });

  test("a marker time in the future refuses", () => {
    expect(code(() => markerStopBoundary(LIVE, both(m({ lastModifiedMs: NOW + MARKER_STOP_FUTURE_SKEW_MS + 1 })), scope, NOW))).toBe("backlog_ops_marker_stop_future");
    expect(code(() => markerStopBoundary(LIVE, both(m({ writtenAtMs: NOW + MARKER_STOP_FUTURE_SKEW_MS + 1 })), scope, NOW))).toBe("backlog_ops_marker_stop_future");
  });
});

describe("checkMarkerStopHeld", () => {
  const scope = [A, B];
  const snap = (live: LiveMarkerStop = LIVE, a: MarkerRead = m(), b: MarkerRead = m()) => ({ live, markers: new Map<string, MarkerRead>([[A, a], [B, b]]) });

  test("unchanged: passes", () => {
    expect(code(() => checkMarkerStopHeld(snap(), snap(), scope))).toBeNull();
  });
  test("a moved deployment or version refuses", () => {
    expect(code(() => checkMarkerStopHeld(snap(), snap({ ...LIVE, deploymentId: "d2" }), scope))).toBe("backlog_ops_marker_stop_superseded");
    expect(code(() => checkMarkerStopHeld(snap(), snap({ ...LIVE, versionId: "v2" }), scope))).toBe("backlog_ops_marker_stop_superseded");
  });
  test("the flag turned off refuses", () => {
    expect(code(() => checkMarkerStopHeld(snap(), snap({ ...LIVE, stoppedByMarker: null }), scope))).toBe("backlog_ops_marker_stop_flag");
  });
  test("a marker gone or invalid refuses", () => {
    expect(code(() => checkMarkerStopHeld(snap(), snap(LIVE, { present: false }), scope))).toBe("backlog_ops_marker_stop_marker");
    expect(code(() => checkMarkerStopHeld(snap(), snap(LIVE, m(), m({ valid: false })), scope))).toBe("backlog_ops_marker_stop_marker");
  });
  test("a rewritten marker refuses even when still valid: the gap between versions was not observed", () => {
    for (const over of [{ version: "ver2" }, { eTag: "e2" }, { lastModifiedMs: CREATED }, { writtenAtMs: CREATED - 1 }])
      expect(code(() => checkMarkerStopHeld(snap(), snap(LIVE, m(over)), scope))).toBe("backlog_ops_marker_stop_changed");
  });
  test("a missing VersionId refuses even when eTag, lastModified and writtenAtMs all match (identical-bytes rewrite)", () => {
    for (const v of [null, ""]) {
      const noVersion = m({ version: v });
      expect(code(() => checkMarkerStopHeld(snap(LIVE, noVersion), snap(LIVE, noVersion), scope))).toBe("backlog_ops_marker_stop_changed");
      expect(code(() => checkMarkerStopHeld(snap(), snap(LIVE, noVersion), scope))).toBe("backlog_ops_marker_stop_changed");
      expect(code(() => checkMarkerStopHeld(snap(LIVE, noVersion), snap(), scope))).toBe("backlog_ops_marker_stop_changed");
    }
    const bare = m({ version: null, eTag: null });
    expect(code(() => checkMarkerStopHeld(snap(LIVE, bare), snap(LIVE, bare), scope))).toBe("backlog_ops_marker_stop_changed");
  });
});

describe("readLiveStop reports createdOn and the flag without refusing on them", () => {
  const TOKEN = "t".repeat(40), DEP = "00000000-0000-4000-8000-00000000d001", VER = "00000000-0000-4000-8000-00000000d002";
  const cf = (bindings: unknown[], createdOn?: string) => (async (url: string) => {
    if (url.endsWith("/deployments")) return new Response(JSON.stringify({ success: true, result: { deployments: [{ id: DEP, ...(createdOn ? { created_on: createdOn } : {}), versions: [{ version_id: VER, percentage: 100 }] }] } }));
    if (url.endsWith(`/versions/${VER}`)) return new Response(JSON.stringify({ success: true, result: { id: VER, resources: { bindings } } }));
    return new Response("{}", { status: 404 });
  }) as unknown as typeof fetch;

  test("flag on, createdOn present", async () => {
    const live = await readLiveStop(TOKEN, cf([{ name: "INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", type: "plain_text", text: "true" }], LIVE.createdOn!));
    expect(live).toEqual({ deploymentId: DEP, versionId: VER, createdOn: LIVE.createdOn, stoppedOrgs: null, fenceMirror: null, stoppedByMarker: "true" });
  });
  test("absent, duplicated or non-plain-text flag reads as null", async () => {
    const F = "INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER";
    for (const b of [[], [{ name: F, type: "plain_text", text: "true" }, { name: F, type: "plain_text", text: "true" }], [{ name: F, type: "secret_text" }]])
      expect((await readLiveStop(TOKEN, cf(b))).stoppedByMarker).toBeNull();
    expect((await readLiveStop(TOKEN, cf([]))).createdOn).toBeNull();
  });
});
