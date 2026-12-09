import { describe, expect, test } from "bun:test";
import { WORK_GROUPS_CONTRACT, workGroupsPageSchema } from "../index";
import {
  WORK_GROUPS_CONTRACT_V2,
  semanticWorkGroupV2Schema,
  workGroupsClientPageSchema,
  workGroupsPageV2Schema,
} from "../v2";
import {
  LABEL_ALIAS,
  buildLabelRequest,
  submitLabelRequest,
  validateLabelOutput,
  type LabelFence,
  type LabelMemberInput,
  type LabelProviderBody,
} from "../label-request";
import { AuthError, createReadApi, type VerifiedIdentity } from "../../../session-read-api/app.ts";
import type { WorkGroupsSource } from "../../../session-read-api/work-groups.ts";
import { memoryLiveness } from "../../../session-read-api/__tests__/support.ts";
import pageOne from "../fixtures/page-one.json";
import pageTwo from "../fixtures/page-two.json";
import afterRevocation from "../fixtures/after-revocation.json";
import a from "../fixtures/v2-a-exact-labelled.json";
import b from "../fixtures/v2-b-old-server-fallback.json";
import c from "../fixtures/v2-c-revoked-member.json";
import d from "../fixtures/v2-d-semantic-shared.json";
import dInputs from "../fixtures/v2-d-semantic-inputs.json";
import dLabelled from "../fixtures/v2-d-semantic-labelled.json";
import e from "../fixtures/v2-e-semantic-reduced-visibility.json";
import f from "../fixtures/v2-f-label-provider-request.json";
import g from "../fixtures/v2-g-label-alias-echo.json";
import h from "../fixtures/v2-h-presend-stale.json";

const clone = <T>(value: T): any => structuredClone(value);
const v1Pages = { pageOne, pageTwo, afterRevocation };
const v2Pages = { a, c, d, dLabelled, e };
const semantic = () => clone(dLabelled.groups.find(group => group.kind === "semantic"));
const LABEL_KEYS = ["title", "titleSource", "generatedSummary", "generation", "labelFallback"] as const;
const strip = (group: any) => { for (const key of LABEL_KEYS) delete group[key]; return group; };
const page = (group: unknown) => ({ ...clone(dLabelled), groups: [group] });
const norm = (text: string) => text.normalize("NFKC").toLowerCase().replace(/\s+/gu, " ").trim();
const v2ok = (value: unknown) => workGroupsPageV2Schema.safeParse(value).success;

describe("work groups contract v2 (source only)", () => {
  test("every v2 page fixture parses with v2 and the client union, and never as v1", () => {
    for (const [name, value] of Object.entries(v2Pages)) {
      const parsed = workGroupsPageV2Schema.safeParse(value);
      expect({ name, issues: parsed.error?.issues ?? [] }).toEqual({ name, issues: [] });
      expect(workGroupsClientPageSchema.parse(value).contract).toBe(WORK_GROUPS_CONTRACT_V2);
      expect(workGroupsPageSchema.safeParse(value).success).toBe(false);
    }
  });

  test("v1 goldens still parse with v1, decode as v1 through the client union, and are not v2", () => {
    for (const value of Object.values(v1Pages)) {
      expect(workGroupsPageSchema.safeParse(value).success).toBe(true);
      expect(workGroupsClientPageSchema.parse(value).contract).toBe(WORK_GROUPS_CONTRACT);
      expect(v2ok(value)).toBe(false);
    }
  });

  test("v1 strict parsing rejects a semantic group and any v2 label key", () => {
    const v1 = clone(pageOne);
    v1.groups = [semantic()];
    expect(workGroupsPageSchema.safeParse(v1).success).toBe(false);
    const labelled = clone(pageOne);
    labelled.groups[0].title = "Any title";
    labelled.groups[0].titleSource = "task_title";
    expect(workGroupsPageSchema.safeParse(labelled).success).toBe(false);
    const origin = clone(pageOne);
    origin.groups[0].members[0].membershipOrigin = "spawn";
    expect(workGroupsPageSchema.safeParse(origin).success).toBe(false);
  });

  test("label keys: generation exactly with model text, fallback only without it, title and summary distinct", () => {
    const exact = clone(a.groups[0]);
    expect(v2ok({ ...clone(a), groups: [{ ...exact, labelFallback: "budget" }] })).toBe(false);
    const noGeneration = clone(exact); delete noGeneration.generation;
    expect(v2ok({ ...clone(a), groups: [noGeneration] })).toBe(false);
    const noSource = clone(exact); delete noSource.titleSource;
    expect(v2ok({ ...clone(a), groups: [noSource] })).toBe(false);
    const repeat = clone(exact); repeat.generatedSummary.text = `${exact.title}: and more`;
    expect(v2ok({ ...clone(a), groups: [repeat] })).toBe(false);
    for (const key of ["title", "generatedSummary", "generation", "labelFallback"])
      expect(v2ok({ ...clone(a), groups: [{ ...strip(clone(exact)), [key]: null }] })).toBe(false);
    expect(v2ok({ ...clone(a), groups: [strip(clone(exact))] })).toBe(true);
    expect(v2ok(c)).toBe(true);
    const deterministicWithGeneration = { ...clone(c.groups[0]), generation: clone(exact.generation) };
    expect(v2ok({ ...clone(c), groups: [deterministicWithGeneration] })).toBe(false);
  });

  test("a semantic group omits the legacy summary key and accepts only model titles", () => {
    expect(v2ok(page({ ...semantic(), summary: null }))).toBe(false);
    expect(v2ok(page({ ...semantic(), summary: "Account migration" }))).toBe(false);
    expect(v2ok(page({ ...semantic(), titleSource: "task_title" }))).toBe(false);
    expect("summary" in semantic()).toBe(false);
    expect(semanticWorkGroupV2Schema.safeParse(semantic()).success).toBe(true);
  });

  test("semantic membership: 2..12 distinct members, origin semantic, own recorded summaries, served whole", () => {
    const one = semantic(); one.members = one.members.slice(0, 1); one.memberCount = 1; one.evidence = one.evidence.slice(0, 1);
    expect(v2ok(page(one))).toBe(false);
    const many = semantic();
    many.members = Array.from({ length: 13 }, (_, i) => ({ ...clone(many.members[0]), session: { source: "synthetic", sessionId: `s-${i}` },
      membershipEvidence: [{ ...clone(many.members[0].membershipEvidence[0]), session: { source: "synthetic", sessionId: `s-${i}` } }] }));
    many.memberCount = 13;
    expect(v2ok(page(many))).toBe(false);
    const wrongOrigin = semantic(); wrongOrigin.members[0].membershipOrigin = "spawn";
    expect(v2ok(page(wrongOrigin))).toBe(false);
    const partial = semantic(); partial.memberCount = 3;
    expect(v2ok(page(partial))).toBe(false);
    const borrowed = semantic(); borrowed.members[0].membershipEvidence = clone(borrowed.members[1].membershipEvidence);
    expect(v2ok(page(borrowed))).toBe(false);
    const fabricated = semantic();
    fabricated.evidence = [{ session: { source: "synthetic", sessionId: "session-a" }, eventId: "invented", observedAt: "2000-01-01T00:00:00Z", kind: "inference" }];
    expect(v2ok(page(fabricated))).toBe(false);
    const noScore = semantic(); delete noScore.members[0].confidence;
    expect(v2ok(page(noScore))).toBe(false);
    const outOfRange = semantic(); outOfRange.confidence.score = 1.2;
    expect(v2ok(page(outOfRange))).toBe(false);
    const badId = semantic(); badId.id = "wg_explicit_spawn_0001";
    expect(v2ok(page(badId))).toBe(false);
  });

  test("exact membership origin is spawn or task_title and must match its evidence", () => {
    const exact = clone(a.groups[0]);
    exact.members[0].membershipOrigin = "semantic";
    expect(v2ok({ ...clone(a), groups: [exact] })).toBe(false);
    const mismatch = clone(a.groups[0]);
    mismatch.members[0].membershipOrigin = "task_title";
    expect(v2ok({ ...clone(a), groups: [mismatch] })).toBe(false);
    const absent = clone(a.groups[0]);
    for (const member of absent.members) delete member.membershipOrigin;
    expect(v2ok({ ...clone(a), groups: [absent] })).toBe(true);
  });

  test("ids never derive from generated text: the same id carries different titles and survives label loss", () => {
    expect(c.groups[0].id).toBe(a.groups[0].id);
    expect(c.groups[0].title).not.toBe(a.groups[0].title);
    const unlabelled = strip(semantic());
    expect(v2ok(page(unlabelled))).toBe(true);
    expect(unlabelled.id).toBe(semantic().id);
    const retitled = semantic(); retitled.title = "Different generated title";
    expect(v2ok(page(retitled))).toBe(true);
    expect(retitled.id).toBe(semantic().id);
  });

  test("(c) revoked member: the full-audience label is never served and the hidden session leaves no trace", () => {
    const text = JSON.stringify(c);
    expect(text).not.toContain("session-helper");
    expect(text).not.toContain(a.groups[0].title);
    expect(text).not.toContain(a.groups[0].generatedSummary.text);
    expect(c.groups[0]).not.toHaveProperty("generation");
    expect(c.groups[0].titleSource).toBe("spawn_root");
    expect(c.groups[0].labelFallback).toBe("pending");
    expect(c.groups[0].memberCount).toBe(c.groups[0].members.length);
  });

  test("(d) option 3 shared fixture: differently titled sessions form one semantic group; no fabricated labels", () => {
    const titles = Object.fromEntries(dInputs.sessions.map(item => [item.session.sessionId, item.taskTitle]));
    const group = d.groups.find(item => item.kind === "semantic")!;
    const ids = group.members.map(member => member.session.sessionId);
    expect(ids).toEqual(dInputs.expected.semanticGroups[0]!.members);
    expect(group.id).toBe(dInputs.expected.semanticGroups[0]!.id);
    expect(new Set(ids.map(id => titles[id])).size).toBe(2);
    const exact = d.groups.filter(item => item.kind === "explicit");
    expect(exact.map(item => item.id)).toEqual(dInputs.expected.exactGroups);
    const grouped = new Set(d.groups.flatMap(item => item.members.map(m => m.session.sessionId)));
    expect(dInputs.expected.ungrouped.every(id => !grouped.has(id))).toBe(true);
    expect(d.labels.state).toBe("off");
    for (const item of [...d.groups, ...e.groups]) for (const key of LABEL_KEYS) expect(item).not.toHaveProperty(key);
    const labelled = dLabelled.groups.find(item => item.kind === "semantic")!;
    expect(strip(clone(labelled))).toEqual(group);
    expect(labelled.id).toBe(group.id);
    // Labels on: the exact group without model text for this audience carries only the deterministic fallback.
    expect(dLabelled.groups[0]).toEqual({ ...d.groups[0], title: "Rotate CI tokens", titleSource: "task_title", labelFallback: "pending" });
  });

  test("(e) reduced visibility omits the whole semantic group and leaves exact groups byte-identical", () => {
    expect(e.groups.map(group => group.id)).toEqual(d.groups.filter(group => group.kind === "explicit").map(group => group.id));
    expect(JSON.stringify(e.groups[0])).toBe(JSON.stringify(d.groups[0]));
    const s1 = dLabelled.groups.find(group => group.kind === "semantic")!;
    const text = JSON.stringify(e);
    for (const leak of ["session-b", s1.id, s1.title, s1.generatedSummary.text, "semantic-suggestions/1", "recorded_summary", "labelFallback"])
      expect(text).not.toContain(leak);
    expect({ ...e, groups: [] }).toEqual({ ...d, groups: [] });
  });

  test("fallback text and generated text never coincide in any fixture", () => {
    const generated = new Set<string>();
    const fallback = new Set<string>();
    for (const fixture of Object.values(v2Pages)) for (const group of fixture.groups as any[]) {
      if (group.generatedSummary) generated.add(norm(group.generatedSummary.text));
      if (group.titleSource === "model") generated.add(norm(group.title));
      else if (group.title !== undefined) fallback.add(norm(group.title));
      if (group.summary) fallback.add(norm(group.summary));
    }
    expect(generated.size).toBeGreaterThan(0);
    expect(fallback.size).toBeGreaterThan(0);
    for (const text of fallback) expect(generated.has(text)).toBe(false);
  });

  test("(b) a server without v2 answers ?contract=2 with 501 param_contract; the retry decodes v1", async () => {
    const identity: VerifiedIdentity = { userId: "example-viewer", orgId: "example-org", workspaceId: b.request.query.workspace, scopes: ["rth:read"] };
    const source: WorkGroupsSource = {
      page: async () => ({ snapshotId: pageOne.snapshotId, asOf: pageOne.asOf, authorizationRevision: "example-revision",
        sourceCoverage: pageOne.sourceCoverage as never, groups: pageOne.groups as never, hasMore: false }),
    };
    const app = createReadApi({
      verify: async (token: string) => { if (token !== "good") throw new AuthError(401, "invalid_token", "invalid"); return identity; },
      adapter: {} as never,
      liveness: memoryLiveness().liveness,
      completeSinceMs: 0,
      directoryWorkspaces: new Set([identity.workspaceId]),
      workGroups: { enabled: true, source, cursorKey: "work-groups-test-cursor-key-32-bytes" },
    });
    const url = (query: Record<string, string>) => `${b.request.path}?${new URLSearchParams(query)}`;
    const first = await app.request(url(b.request.query), { headers: { authorization: "Bearer good" } });
    expect(first.status).toBe(b.response.status);
    expect(((await first.json()) as any).error).toEqual(b.response.body.error);
    const retry = await app.request(url(b.retry.query), { headers: { authorization: "Bearer good" } });
    expect(retry.status).toBe(200);
    const decoded = workGroupsClientPageSchema.parse(await retry.json());
    expect(decoded.contract).toBe(WORK_GROUPS_CONTRACT);
    expect(b.retryPage).toBe("page-one.json");
    expect(workGroupsClientPageSchema.parse(pageOne).contract).toBe(WORK_GROUPS_CONTRACT);
  });
});

describe("label provider request (source only)", () => {
  const fence = f.local.fence as LabelFence;
  const members = f.local.members as LabelMemberInput[];
  const build = (newAlias?: () => string) =>
    buildLabelRequest({ fence, members, providerModel: f.body.model, ...(newAlias ? { newAlias } : {}) });
  const injected = () => { const aliases = f.local.aliases.map(item => item.alias); let i = 0; return () => aliases[i++]!; };

  test("(f) the exact serialized body carries only the allowlist and no tenant, session or fence identifier", () => {
    const request = build(injected());
    expect(request.body).toEqual(f.body as unknown as LabelProviderBody);
    expect(JSON.stringify(request.body)).toBe(f.serializedBody);
    expect(Object.keys(request.body).sort()).toEqual(["input", "instructions", "max_output_tokens", "model", "store", "text"]);
    const message = JSON.parse(request.body.input[0].content[0].text);
    expect(Object.keys(message).sort()).toEqual(["inputsFingerprint", "members", "promptVersion", "schemaVersion"]);
    for (const member of message.members) expect(Object.keys(member).sort()).toEqual(["alias", "role", "summary"]);
    expect(message.inputsFingerprint).toBe(fence.inputsFingerprint);
    const forbidden = [
      fence.orgId, fence.workspaceId, fence.audienceKey, fence.candidateGeneration!, fence.authorizationRevision,
      fence.eraseGeneration, fence.summaryEvidence, fence.modelAlias, fence.requestId,
      ...members.flatMap(member => [member.sessionId, member.source]),
    ];
    for (const value of forbidden) expect(f.serializedBody).not.toContain(value);
    for (const key of ["orgId", "workspaceId", "audience", "session", "source", "controls", "generation", "requestId", "metadata", "user", "tools"])
      expect(Object.keys(request.body)).not.toContain(key);
  });

  test("(f) aliases are fresh per request, random-shaped and refused when reused", () => {
    const first = build();
    const second = build();
    const aliases = [...first.aliases, ...second.aliases].map(item => item.alias);
    expect(new Set(aliases).size).toBe(aliases.length);
    for (const alias of aliases) {
      expect(alias).toMatch(LABEL_ALIAS);
      for (const member of members) expect(alias).not.toContain(member.sessionId);
    }
    expect(() => build(() => "a_0000000000000000")).toThrow("label_request_alias_not_fresh");
    expect(() => build(() => "session-a")).toThrow("label_request_alias_not_fresh");
  });

  test("(g) an output echoing a valid supplied alias is refused; the fixed group stays valid unlabelled", () => {
    const request = build(injected());
    for (const output of g.refusedOutputs)
      expect(validateLabelOutput(output, request, fence.inputsFingerprint)).toEqual({ ok: false, reason: "unsafe_output", detail: "alias_echo" });
    expect(validateLabelOutput(JSON.stringify(g.acceptedOutput), request, fence.inputsFingerprint)).toEqual({
      ok: true, title: g.acceptedOutput.title, summary: g.acceptedOutput.summary,
    });
    const refused = (patch: Record<string, string>) => validateLabelOutput({ ...g.acceptedOutput, ...patch }, request, fence.inputsFingerprint);
    expect(refused({ inputsFingerprint: `sha256:${"0".repeat(64)}` })).toMatchObject({ ok: false, detail: "fingerprint_echo" });
    expect(refused({ summary: "See https://example.invalid for the related work on the account move." })).toMatchObject({ ok: false });
    expect(refused({ title: "Account a_0123456789abcdef" })).toMatchObject({ ok: false });
    expect(refused({ summary: "Account migration, which moves the service." })).toMatchObject({ ok: false, detail: "summary_repeats_title" });
    expect(validateLabelOutput({ ...g.acceptedOutput, members: [] }, request, fence.inputsFingerprint)).toMatchObject({ ok: false, detail: "schema" });
    expect(v2ok(page(strip(semantic())))).toBe(true);
  });

  test("(h) a fence that moves during the admission wait sends nothing; the recheck runs after every wait", async () => {
    const request = build(injected());
    for (const stale of h.staleCases) {
      const order: string[] = [];
      let sent = 0;
      const result = await submitLabelRequest({
        captured: h.captured as LabelFence,
        body: request.body,
        waitForAdmission: async () => { order.push("wait"); },
        readFence: async () => { order.push("recheck"); return { ...(h.captured as LabelFence), ...(stale.change as Partial<LabelFence>) }; },
        send: async () => { sent++; return "response"; },
      });
      expect({ name: stale.name, result, sent }).toEqual({ name: stale.name, result: h.expected.result as never, sent: h.expected.requestsSent });
      expect(order).toEqual(["wait", "recheck"]);
    }
    let sent = 0;
    const order: string[] = [];
    const fresh = await submitLabelRequest({
      captured: h.captured as LabelFence,
      body: request.body,
      waitForAdmission: async () => { order.push("wait"); },
      readFence: async () => { order.push("recheck"); return clone(h.captured); },
      send: async (body) => { order.push("send"); sent++; expect(body).toBe(request.body); return "response"; },
    });
    expect(fresh).toEqual({ sent: true, response: "response" });
    expect(sent).toBe(1);
    expect(order).toEqual(["wait", "recheck", "send"]);
  });
});
