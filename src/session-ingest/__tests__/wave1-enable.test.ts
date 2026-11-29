/**
 * The wave-1 enable (backlog-ops.ts, wave-sequence.ts): the marker and hold executes run only for ONE org of the
 * reviewed, ordered three-org-hash sequence (Pipeline 3d02ce5dc0d9 / ce7f873b26d6, replacing the two-org pair), never
 * ids: the run names it (wave_org) and its secret scope is exactly it. The sequence's shape and order, one-org matching
 * (extra, repeated, substituted, outside, empty and unset scopes refuse), the dispatch hold, the credential step's
 * refusal before any credential, the tools' own check, and the dry's `enable_scope` record. The predecessor rule and
 * wave-complete-dry: wave1-one-org.test.ts.
 */
import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { evidenceHash } from "../authority-evidence.ts";
import {
  BACKLOG_OPS_HOLD_ENABLED_ORG_HASHES, BACKLOG_OPS_MARKER_ENABLED_ORG_HASHES, backlogOpsDispatch, enabledListsAgree, enabledScope, requireScopeEnabled,
  validEnabledOrgHashes,
} from "../backlog-ops.ts";
import { backlogOpsRun } from "../../../scripts/backlog-ops.ts";

const cleanups: (() => void)[] = [];
afterEach(() => { for (const c of cleanups.splice(0)) c(); });
const code = (fn: () => unknown) => { try { fn(); return null; } catch (e) { return (e as { code?: string }).code ?? String(e); } };
const SHA = "1".repeat(40);
const A = "5e5e5e5e-0000-4000-8000-00000000000a", B = "5e5e5e5e-0000-4000-8000-00000000000b", C = "5e5e5e5e-0000-4000-8000-00000000000c";
const D = "5e5e5e5e-0000-4000-8000-00000000000d"; // outside the sequence
const H = (o: string) => evidenceHash("org", o);
const SEQ = [H(A), H(B), H(C)];

test("the sequence: empty, or exactly three distinct org hashes in order; the hold and marker sequences are the same orgs in the same order", () => {
  expect(validEnabledOrgHashes([])).toBe(true);
  expect(validEnabledOrgHashes(SEQ)).toBe(true);
  for (const bad of [[H(A)], [H(A), H(B)], [H(A), H(B), H(C), H(D)], [H(A), H(A), H(B)], [A, B, C], ["h_" + "z".repeat(32), H(B), H(C)], ["H_" + "a".repeat(32), H(B), H(C)]])
    expect([bad, validEnabledOrgHashes(bad)]).toEqual([bad, false]);
  expect(enabledListsAgree([], [])).toBe(true);
  expect(enabledListsAgree(SEQ, [...SEQ])).toBe(true);
  expect(enabledListsAgree(SEQ, [...SEQ].reverse())).toBe(false); // order is part of the plan
  expect(enabledListsAgree(SEQ, [])).toBe(false);
  expect(enabledListsAgree(SEQ, [H(A), H(B), H(D)])).toBe(false);
  // The shipped sequences are well formed, agree and are EMPTY (held); they carry hashes only, never an org id.
  expect(BACKLOG_OPS_MARKER_ENABLED_ORG_HASHES).toEqual([]);
  expect(BACKLOG_OPS_HOLD_ENABLED_ORG_HASHES).toEqual([]);
  expect(enabledListsAgree(BACKLOG_OPS_MARKER_ENABLED_ORG_HASHES, BACKLOG_OPS_HOLD_ENABLED_ORG_HASHES)).toBe(true);
  for (const f of ["../backlog-ops.ts", "../wave-sequence.ts"])
    expect(readFileSync(new URL(f, import.meta.url), "utf8")).not.toMatch(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/u);
});

test("one-org scope: exactly one org of the sequence matches (and, given wave_org, exactly it); extra, repeated, outside, empty or unset scopes do not", () => {
  for (const o of [A, B, C]) expect(enabledScope([H(o)], SEQ)).toBe("match");
  expect(enabledScope([H(A)], SEQ, H(A))).toBe("match");
  expect(enabledScope([H(A)], SEQ, H(B))).toBe("mismatch"); // the scope is not the org the dispatch names
  for (const [name, scope] of [["pair", [H(A), H(B)]], ["all three", SEQ], ["outside", [H(D)]], ["repeated", [H(A), H(A)]], ["unset", null], ["empty", []]] as const)
    expect([name, enabledScope(scope as never, SEQ)]).toEqual([name, "mismatch"]);
  expect(enabledScope([H(A)], [])).toBe("disabled");
  expect(enabledScope([H(A)], [H(A), H(B)])).toBe("mismatch"); // a malformed sequence never matches
  // requireScopeEnabled: active agreeing sequences AND the scope exactly wave_org; returns the position; no switch path.
  const L = { marker: SEQ, hold: SEQ };
  expect([A, B, C].map((o) => requireScopeEnabled([H(o)], L, "hold", "x_refused", H(o)))).toEqual([0, 1, 2]);
  expect(requireScopeEnabled([H(C)], L, "marker", "x_refused", H(C))).toBe(2);
  expect(code(() => requireScopeEnabled([H(A)], { marker: [], hold: [] }, "marker", "x_refused", H(A)))).toBe("x_refused");
  expect(code(() => requireScopeEnabled([H(A)], { marker: SEQ, hold: [] }, "marker", "x_refused", H(A)))).toBe("x_refused"); // disagree
  expect(code(() => requireScopeEnabled([H(A)], { marker: SEQ, hold: [H(B), H(A), H(C)] }, "hold", "x_refused", H(A)))).toBe("x_refused"); // order
  for (const [scope, org] of [[[H(A)], null], [[H(A)], H(B)], [[H(A), H(B)], H(A)], [[H(D)], H(D)], [null, H(A)], [[], H(A)], [[H(A), H(A)], H(A)]] as const)
    expect(code(() => requireScopeEnabled(scope as never, L, "marker", "x_refused", org))).toBe("x_refused");
});

test("dispatch: the executes stay held while the shipped sequence is empty; with a sequence, a hold or marker execute must name ONE org of it (ORG in the confirmation)", () => {
  const W = "h_" + "7".repeat(32);
  const marker = (org: string | null) => ({ BACKLOG_OPS_MODE: "marker-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "605", BACKLOG_OPS_AUTHORITY_RUN: "601",
    BACKLOG_OPS_BACKFILL_RUN: "602", BACKLOG_OPS_FULL_BACKFILL_RUN: "603", BACKLOG_OPS_RESHARD_RUN: "604", BACKLOG_OPS_WAVE_ID: W, ...(org ? { BACKLOG_OPS_WAVE_ORG: org } : {}),
    BACKLOG_OPS_CONFIRMATION: `MARKER-EXECUTE ${SHA} DRY 605 BACKFILL 602 FULL 603 RESHARD 604 AUTHORITY 601 WAVE ${W}${org ? ` ORG ${org}` : ""}` });
  const hold = (org: string | null) => ({ BACKLOG_OPS_MODE: "hold-install-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "801", ...(org ? { BACKLOG_OPS_WAVE_ORG: org } : {}),
    BACKLOG_OPS_CONFIRMATION: `HOLD-INSTALL-EXECUTE ${SHA} DRY 801${org ? ` ORG ${org}` : ""}` });
  const d = (env: Record<string, string>, m: readonly string[], h: readonly string[]) => code(() => backlogOpsDispatch(env, true, false, false, false, false, { marker: m, hold: h }));
  expect(d(marker(H(A)), [], [])).toBe("backlog_ops_marker_held");
  expect(d(hold(H(A)), [], [])).toBe("backlog_ops_hold_held");
  expect(d(marker(H(A)), SEQ, SEQ)).toBeNull();
  expect(d(hold(H(A)), SEQ, SEQ)).toBeNull();
  expect(d(marker(null), SEQ, SEQ)).toBe("backlog_ops_wave_org"); // the org is required
  expect(d(hold(H(D)), SEQ, SEQ)).toBe("backlog_ops_wave_org"); // outside the sequence
  expect(d(hold(A), SEQ, SEQ)).toBe("backlog_ops_wave_org"); // a raw id, never a hash
  expect(d({ ...hold(H(A)), BACKLOG_OPS_CONFIRMATION: `HOLD-INSTALL-EXECUTE ${SHA} DRY 801` }, SEQ, SEQ)).toBe("backlog_ops_confirmation"); // ORG not confirmed
  expect(d({ ...hold(H(A)), BACKLOG_OPS_CONFIRMATION: `HOLD-INSTALL-EXECUTE ${SHA} DRY 801 ORG ${H(B)}` }, SEQ, SEQ)).toBe("backlog_ops_confirmation");
  expect(d(marker(H(A)), [H(A), H(B)], [H(A), H(B)])).toBe("backlog_ops_marker_held"); // malformed (the old pair)
  expect(d(marker(H(A)), SEQ, [])).toBe("backlog_ops_marker_held"); // the sequences disagree
  // The legacy switches no longer enable anything: all on, sequences empty: still held.
  expect(code(() => backlogOpsDispatch(marker(H(A)), true, true, true, true, true, { marker: [], hold: [] }))).toBe("backlog_ops_marker_held");
  expect(code(() => backlogOpsDispatch(hold(H(A)), true, true, true, true, true, { marker: [], hold: [] }))).toBe("backlog_ops_hold_held");
  // hold-dry and marker-dry need no enable.
  expect(code(() => backlogOpsDispatch({ BACKLOG_OPS_MODE: "hold-dry", BACKLOG_OPS_SHA: SHA }))).toBeNull();
});

test("the credential step: a hold or marker execute outside the enabled pair is refused BEFORE any credential; hold-dry records enable_scope", async () => {
  const temp = mkdtempSync(join(tmpdir(), "wave1-enable-"));
  cleanups.push(() => rmSync(temp, { recursive: true, force: true }));
  const target = {
    BACKLOG_OPS_BUCKET: "96bulls-aws-sessions-prod-transcripts-000000000000", BACKLOG_OPS_REGION: "us-east-1",
    BACKLOG_OPS_KMS_KEY_ARN: "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000",
    BACKLOG_OPS_DRY_ROLE_ARN: "arn:aws:iam::000000000000:role/dry", BACKLOG_OPS_EXECUTE_ROLE_ARN: "arn:aws:iam::000000000000:role/exec",
  };
  let fetched = 0;
  const fetcher = (async (url: string) => {
    fetched++;
    if (url.startsWith("https://token.example/")) return new Response(JSON.stringify({ value: "a.b.c" }));
    return new Response(`<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId><SecretAccessKey>s</SecretAccessKey>
      <SessionToken>t</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`);
  }) as unknown as typeof fetch;
  const { SCHEMA_RELEASE: P } = await import("../../hoopdb/schema-release-contract.ts");
  const ownerUrl = `postgresql://${P.owner}.${P.project}:p%40ss@${P.host}:${P.port}/${P.database}?sslmode=verify-full`;
  const base = { ...target, BACKLOG_OPS_SHA: SHA, GITHUB_SHA: SHA, GITHUB_RUN_ID: "900", RUNNER_TEMP: temp, SUPABASE_MIGRATION_OWNER_URL: ownerUrl,
    ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "bearer" };
  // hold-dry over A+B: the child's summary is irrelevant here; the receipt records how the scope stands.
  const lines: string[] = [];
  const log = console.log;
  console.log = (...a: unknown[]) => { lines.push(a.join(" ")); };
  try {
    await backlogOpsRun({ ...base, BACKLOG_OPS_MODE: "hold-dry", BACKLOG_OPS_ORGS: [A, B].join(",") }, { fetcher, runChild: async () => ({ code: 1, stdout: JSON.stringify({ refused: "internal_error" }) }) });
  } finally { console.log = log; }
  const receipt = JSON.parse(lines.find((l) => l.startsWith("backlog_ops_receipt "))!.slice("backlog_ops_receipt ".length));
  const expected = enabledScope([A, B].map(H), BACKLOG_OPS_HOLD_ENABLED_ORG_HASHES);
  expect(receipt.enable_scope).toBe(expected);
  expect(JSON.stringify(receipt)).not.toContain(A);
  // A hold execute: with the shipped (empty) lists the dispatch already refuses; the credential step's own check is the
  // shared requireScopeEnabled, exercised above. Either way no credential was read for it.
  const before = fetched;
  await expect(backlogOpsRun({ ...base, BACKLOG_OPS_MODE: "hold-install-execute", BACKLOG_OPS_ORGS: [A, C].join(","), BACKLOG_OPS_DRY_RUN: "801",
    BACKLOG_OPS_CONFIRMATION: `HOLD-INSTALL-EXECUTE ${SHA} DRY 801` }, { fetcher })).rejects.toMatchObject({ code: expect.stringMatching(/^backlog_ops_hold_(held|scope_not_enabled)$/u) });
  // With a synthetic sequence the dispatch passes, and the credential step refuses a scope that is not exactly wave_org.
  for (const orgs of [[A, C], [B], [A, B, C]])
    await expect(backlogOpsRun({ ...base, BACKLOG_OPS_MODE: "hold-install-execute", BACKLOG_OPS_ORGS: orgs.join(","), BACKLOG_OPS_DRY_RUN: "801", BACKLOG_OPS_WAVE_ORG: H(A),
      BACKLOG_OPS_CONFIRMATION: `HOLD-INSTALL-EXECUTE ${SHA} DRY 801 ORG ${H(A)}` }, { fetcher, enabledOrgHashes: { marker: SEQ, hold: SEQ } }))
      .rejects.toMatchObject({ code: "backlog_ops_hold_scope_not_enabled" });
  expect(fetched).toBe(before);
});

const SYNTH = { marker: SEQ, hold: SEQ }; // a SYNTHETIC reviewed sequence (A, B, C), tests only

test("both real CLIs with a populated (synthetic) sequence: exactly one org of it passes the enable and moves on; any other --org set is held, naming no org", async () => {
  const marker = await import("../../../scripts/backlog-marker.ts");
  const hold = await import("../../../scripts/backlog-hold.ts");
  const margs = (orgs: string[]) => ["execute", "--bucket", "transcripts", "--region", "us-east-1", "--sha", SHA, "--authority-run", "1", "--backfill-run", "2",
    "--full-run", "3", "--reshard-run", "4", "--kms-key-arn", "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000", ...orgs.flatMap((o) => ["--org", o]),
    "--wave-org", H(orgs[0] ?? A)];
  const hargs = (orgs: string[]) => ["install", "--bucket", "transcripts", "--region", "us-east-1", "--sha", SHA, "--dry-run", "801", ...orgs.flatMap((o) => ["--org", o]), "--wave-org", H(orgs[0] ?? A)];
  const mcode = async (orgs: string[], lists = SYNTH) => { try { await marker.main(margs(orgs), {}, { stdin: () => "not json", enabledOrgHashes: lists }); return null; } catch (e) { return (e as { code?: string }).code; } };
  const hcode = async (orgs: string[], lists = SYNTH) => { try { await hold.main(hargs(orgs), { stdin: () => "not json", enabledOrgHashes: lists }); return null; } catch (e) { return (e as { code?: string }).code; } };
  // One org of the sequence passes the enable; the next refusal is the stdin parse (nothing past the enable was reached).
  for (const o of [A, B, C]) {
    expect(await mcode([o])).toBe("stdin_invalid");
    expect(await hcode([o])).toBe("stdin_invalid");
  }
  // A repeated --org refuses in each CLI's own argument check, before the enable (either way it never runs).
  for (const c of [await mcode([A, A]), await hcode([A, A])]) expect(c === null || c === "stdin_invalid").toBe(false);
  for (const orgs of [[A, B], [A, C], [A, B, C], [D]]) {
    expect([orgs.length, await mcode(orgs)]).toEqual([orgs.length, "marker_execute_held"]);
    expect([orgs.length, await hcode(orgs)]).toEqual([orgs.length, "hold_execute_held"]);
  }
  // The intended org is separate from --org: a missing one is usage, a mismatched one is held.
  expect(await (async () => { try { await hold.main(hargs([A]).slice(0, -2), { stdin: () => "not json", enabledOrgHashes: SYNTH }); return null; } catch (e) { return (e as { code?: string }).code; } })()).toBe("usage");
  expect(await (async () => { try { await hold.main([...hargs([A]).slice(0, -1), H(B)], { stdin: () => "not json", enabledOrgHashes: SYNTH }); return null; } catch (e) { return (e as { code?: string }).code; } })()).toBe("hold_execute_held");
  expect(await (async () => { try { await marker.main([...margs([A]).slice(0, -1), H(B)], {}, { stdin: () => "not json", enabledOrgHashes: SYNTH }); return null; } catch (e) { return (e as { code?: string }).code; } })()).toBe("marker_execute_held");
  // Production sequences (empty): held for every org.
  expect(await mcode([A], { marker: [], hold: [] })).toBe("marker_execute_held");
  expect(await hcode([A], { marker: [], hold: [] })).toBe("hold_execute_held");
});

test("the scope-check step: given only the inputs and the scope secret, it refuses any scope but exactly wave_org and passes that org; other modes pass through", async () => {
  const { backlogOpsScopeCheck } = await import("../../../scripts/backlog-ops.ts");
  const hold = { BACKLOG_OPS_MODE: "hold-install-execute", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_DRY_RUN: "801", BACKLOG_OPS_WAVE_ORG: H(A),
    BACKLOG_OPS_CONFIRMATION: `HOLD-INSTALL-EXECUTE ${SHA} DRY 801 ORG ${H(A)}` };
  expect(backlogOpsScopeCheck({ ...hold, BACKLOG_OPS_ORGS: A }, SYNTH)).toBe("checked");
  for (const orgs of ["", B, D, [A, C].join(","), [A, B, C].join(",")])
    expect([orgs.length, code(() => backlogOpsScopeCheck({ ...hold, BACKLOG_OPS_ORGS: orgs }, SYNTH))]).toEqual([orgs.length, "backlog_ops_hold_scope_not_enabled"]);
  expect(code(() => backlogOpsScopeCheck({ ...hold, BACKLOG_OPS_ORGS: A }))).toBe("backlog_ops_hold_held"); // shipped sequences empty
  expect(backlogOpsScopeCheck({ BACKLOG_OPS_MODE: "hold-dry", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_ORGS: A })).toBe("not_applicable");
  // The workflow runs it before every step that holds another secret, with the scope secret alone.
  const yml = readFileSync(new URL("../../../.github/workflows/backlog-ops.yml", import.meta.url), "utf8");
  const at = yml.indexOf("- name: Check the wave-1 enabled scope"), recheck = yml.indexOf("- name: Recheck live gates"), tool = yml.indexOf("- name: Run the backlog tool");
  expect(at > 0 && at < recheck && recheck < tool).toBe(true);
  const block = yml.slice(at, recheck);
  expect(block).toContain("run: bun scripts/backlog-ops-scope-check.ts");
  expect(block.match(/secrets\.[A-Z_]+/gu)).toEqual(["secrets.BACKLOG_OPS_ORGS"]);
});

test("hold-dry with a populated (synthetic) sequence records enable_scope match for one org of it and mismatch otherwise (marker-dry: marker-publication.test.ts)", async () => {
  const temp = mkdtempSync(join(tmpdir(), "wave1-mdry-"));
  cleanups.push(() => rmSync(temp, { recursive: true, force: true }));
  const { backlogOpsRun: run } = await import("../../../scripts/backlog-ops.ts");
  const target = { BACKLOG_OPS_BUCKET: "96bulls-aws-sessions-prod-transcripts-000000000000", BACKLOG_OPS_REGION: "us-east-1",
    BACKLOG_OPS_KMS_KEY_ARN: "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000",
    BACKLOG_OPS_DRY_ROLE_ARN: "arn:aws:iam::000000000000:role/dry", BACKLOG_OPS_EXECUTE_ROLE_ARN: "arn:aws:iam::000000000000:role/exec" };
  const { SCHEMA_RELEASE: P } = await import("../../hoopdb/schema-release-contract.ts");
  const fetcher = (async (url: string) => url.startsWith("https://token.example/") ? new Response(JSON.stringify({ value: "a.b.c" }))
    : new Response(`<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId><SecretAccessKey>s</SecretAccessKey>
      <SessionToken>t</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`)) as unknown as typeof fetch;
  const runOnce = async (orgs: string[], dir: string) => {
    const lines: string[] = [];
    const log = console.log;
    console.log = (...a: unknown[]) => { lines.push(a.join(" ")); };
    try {
      // hold-dry: no bindings needed; the same receipt path as marker-dry for enable_scope.
      await run({ ...target, BACKLOG_OPS_MODE: "hold-dry", BACKLOG_OPS_SHA: SHA, BACKLOG_OPS_ORGS: orgs.join(","), GITHUB_SHA: SHA, GITHUB_RUN_ID: "901", RUNNER_TEMP: dir,
        SUPABASE_MIGRATION_OWNER_URL: `postgresql://${P.owner}.${P.project}:p%40ss@${P.host}:${P.port}/${P.database}?sslmode=verify-full`,
        ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "bearer" },
        { fetcher, runChild: async () => ({ code: 1, stdout: JSON.stringify({ refused: "internal_error" }) }), enabledOrgHashes: SYNTH });
    } finally { console.log = log; }
    return JSON.parse(lines.find((l) => l.startsWith("backlog_ops_receipt "))!.slice("backlog_ops_receipt ".length));
  };
  expect((await runOnce([A], join(temp, "1"))).enable_scope).toBe("match");
  expect((await runOnce([C], join(temp, "2"))).enable_scope).toBe("match");
  expect((await runOnce([A, B], join(temp, "3"))).enable_scope).toBe("mismatch");
  expect((await runOnce([D], join(temp, "4"))).enable_scope).toBe("mismatch");
});
