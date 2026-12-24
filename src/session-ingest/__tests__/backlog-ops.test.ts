/**
 * Contract, GitHub gate, credential step and workflow shape for the guarded backlog-ops workflow
 * (src/session-ingest/backlog-ops.ts, scripts/backlog-ops-github.ts, scripts/backlog-ops.ts,
 * .github/workflows/backlog-ops.yml), in the style of the 058000 prebuild gate tests. GitHub and STS are mocked;
 * nothing reaches the network or a database.
 */
import { tmpdir } from "node:os";
import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { backlogOpsGithubGate } from "../../../scripts/backlog-ops-github.ts";
import {
  BACKLOG_OPS_CHILD_ENV,
  assumeRole,
  backlogOpsChildSpawn,
  backlogOpsMarkerQuiet,
  backlogOpsMarkerStdin,
  backlogOpsRun,
  backlogOpsStopAt,
  checkBoundReceipts,
  toolDbUrl,
  type ChildSpec,
} from "../../../scripts/backlog-ops.ts";
import { SCHEMA_RELEASE as P } from "../../hoopdb/schema-release-contract.ts";
import { checkLiveMirror, checkLiveStop, readLiveStop, requireNoLaterStopDeploy } from "../admission-stop.ts";
import { PRIVATE_INGEST_RELEASE } from "../private-ingest-release.ts";
import {
  BACKLOG_OPS_BINDING_MAX_AGE_MS,
  BACKLOG_OPS_CATCHUP_MARGIN_MS,
  BACKLOG_OPS_DRY_ENVIRONMENT,
  BACKLOG_OPS_EXECUTE_ENABLED,
  BACKLOG_OPS_EXECUTE_ENVIRONMENT,
  BACKLOG_OPS_FINGERPRINT_FIELDS,
  BACKLOG_OPS_MIN_SESSION_REMAINING_MS,
  BACKLOG_OPS_MODES,
  BACKLOG_OPS_RECEIPT_ARTIFACT,
  BACKLOG_OPS_RECEIPT_CONTRACT,
  BACKLOG_OPS_STOP_READBACK_ARTIFACT,
  BACKLOG_OPS_STOP_WORKFLOW,
  BACKLOG_OPS_WORKFLOW,
  backlogOpsStopRunName,
  backlogOpsBindings,
  backlogOpsCatchupCreated,
  backlogOpsConfirmation,
  backlogOpsDispatch,
  backlogOpsEnvironment,
  backlogOpsLedgerEnv,
  backlogOpsLedgerId,
  backlogOpsLedgerTarget,
  backlogOpsNoHeadParity,
  backlogOpsReceipt,
  backlogOpsRearm,
  BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS,
  backlogOpsRevisionsSince,
  backlogOpsRole,
  backlogOpsRunName,
  backlogOpsScope,
  backlogOpsStopAtFromReadback,
  backlogOpsStopWindow,
  backlogOpsCloudflareToken,
  backlogOpsWithStopInForce,
  backlogOpsTarget,
  backlogOpsToolArgs,
  BACKLOG_OPS_QUIET_DEFAULT_SECONDS,
  BACKLOG_OPS_STOP_READBACK_STATUS,
  checkBoundReceipt,
  checkMarkerQuietReceipt,
  checkQuietGuarantee,
  checkRefreshFingerprint,
  checkStsExpiration,
  BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS,
  BACKLOG_OPS_MARKER_QUIET_SKEW_MS,
  countsOnly,
  parseStsCredentials,
  type BacklogOpsMode,
} from "../backlog-ops.ts";

/** The stop deploy's head sha (deploy-private-ingest-worker runs at whatever main was then). */
const STOP_SHA = "2".repeat(40);
const sha = "1".repeat(40), DRY = "111", BACKFILL = "222", EXPORT = "333", FULL = "444", STOP = "666", QUIET = "777";
/** The marker tests' scope id (ORG1 alone), as a marker-dry receipt shows it. */
const MARKER_SCOPE = () => backlogOpsScope({ BACKLOG_OPS_ORGS: "11111111-2222-4333-8444-555555555555" }).id;
/** A marker's catch-up created_at (after SINCE, in the past). */
const CREATED = 1_700_000_000_000 + 3_600_000;
const code = async (fn: () => unknown) => {
  try { await fn(); return null; } catch (e) { return (e as { code?: string }).code ?? String(e); }
};
const codeSync = (fn: () => unknown) => {
  try { fn(); return null; } catch (e) { return (e as { code?: string }).code ?? String(e); }
};

const target = {
  BACKLOG_OPS_BUCKET: "96bulls-aws-sessions-prod-transcripts-000000000000",
  BACKLOG_OPS_REGION: "us-east-1",
  BACKLOG_OPS_KMS_KEY_ARN: "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-4000-8000-000000000000",
  BACKLOG_OPS_DRY_ROLE_ARN: "arn:aws:iam::000000000000:role/96bulls-aws-sessions-prod-backlog-ops-read",
  BACKLOG_OPS_EXECUTE_ROLE_ARN: "arn:aws:iam::000000000000:role/96bulls-aws-sessions-prod-backlog-ops-write",
};
const dispatchEnv = (mode: BacklogOpsMode, extra: Record<string, string> = {}) => {
  const tool = mode.split("-")[0];
  const exec = mode.endsWith("-execute");
  const catchup = mode.startsWith("backfill-catchup-");
  // A marker mode binds its catch-up (BACKFILL) and that catch-up's FULL, on the dry run too.
  const marker = mode.startsWith("marker-");
  const d = {
    BACKLOG_OPS_MODE: mode, BACKLOG_OPS_SHA: sha,
    BACKLOG_OPS_DRY_RUN: exec ? DRY : "",
    BACKLOG_OPS_BACKFILL_RUN: (exec && tool !== "backfill") || marker ? BACKFILL : "",
    BACKLOG_OPS_EXPORT_RUN: exec && tool === "drain" ? EXPORT : "",
    // A catch-up always binds the FULL run it follows.
    ...(catchup || marker ? { BACKLOG_OPS_FULL_BACKFILL_RUN: FULL } : {}),
    // admission-quiet-dry always names its stop deploy; marker-execute its stop deploy and its quiet observation.
    ...(mode === "admission-quiet-dry" || mode === "marker-execute" ? { BACKLOG_OPS_STOP_DEPLOY_RUN: STOP } : {}),
    ...(mode === "marker-execute" ? { BACKLOG_OPS_QUIET_RUN: QUIET } : {}),
  };
  // A marker-execute's ATTEST clause names the scope id (ORG1's here, the scope the marker tests run under).
  const confirmation = exec ? backlogOpsConfirmation({ mode, sha, dryRun: d.BACKLOG_OPS_DRY_RUN,
    backfillRun: d.BACKLOG_OPS_BACKFILL_RUN || null, exportRun: d.BACKLOG_OPS_EXPORT_RUN || null, fullBackfillRun: catchup || marker ? FULL : null,
    attestScope: mode === "marker-execute" ? MARKER_SCOPE() : null,
    ...(mode === "marker-execute" ? { stopDeployRun: STOP, quietRun: QUIET } : {}) }) : "";
  return { ...d, BACKLOG_OPS_CONFIRMATION: confirmation, ...extra };
};

// ---- dispatch ----

test("fifteen modes (presence, verify and admission-quiet dry only; the backfill refresh's and catch-up's own two; the marker's two); executes are enabled, and refuse before anything else while disabled", () => {
  expect([...BACKLOG_OPS_MODES]).toEqual(["backfill-dry", "backfill-execute", "export-dry", "export-execute", "drain-dry", "drain-execute", "presence-dry",
    "backfill-refresh-dry", "backfill-refresh-execute", "backfill-catchup-dry", "backfill-catchup-execute", "marker-dry", "marker-execute", "verify-dry",
    "admission-quiet-dry"]);
  expect(BACKLOG_OPS_EXECUTE_ENABLED).toBe(true);
  for (const mode of BACKLOG_OPS_MODES) {
    const exec = mode.endsWith("-execute");
    expect(codeSync(() => backlogOpsDispatch(dispatchEnv(mode), false))).toBe(exec ? "backlog_ops_dormant" : null);
    expect(codeSync(() => backlogOpsDispatch(dispatchEnv(mode), true))).toBeNull();
  }
  for (const mode of ["drain", "apply", "DRAIN-DRY", "drain-dry ", ""])
    expect(codeSync(() => backlogOpsDispatch({ BACKLOG_OPS_MODE: mode, BACKLOG_OPS_SHA: sha }))).toBe("backlog_ops_inputs");
  expect(codeSync(() => backlogOpsDispatch({ BACKLOG_OPS_MODE: "drain-dry", BACKLOG_OPS_SHA: "1".repeat(39) }))).toBe("backlog_ops_inputs");
});

test("typed bindings: each execute binds exactly its runs and the exact confirmation; dry modes bind nothing", () => {
  const on = (mode: BacklogOpsMode, extra: Record<string, string>) => codeSync(() => backlogOpsDispatch(dispatchEnv(mode, extra), true));
  expect(on("backfill-execute", { BACKLOG_OPS_DRY_RUN: "" })).toBe("backlog_ops_dry_run");
  expect(on("backfill-execute", { BACKLOG_OPS_BACKFILL_RUN: BACKFILL })).toBe("backlog_ops_backfill_run");
  expect(on("export-execute", { BACKLOG_OPS_BACKFILL_RUN: "" })).toBe("backlog_ops_backfill_run");
  expect(on("export-execute", { BACKLOG_OPS_EXPORT_RUN: EXPORT })).toBe("backlog_ops_export_run");
  expect(on("drain-execute", { BACKLOG_OPS_EXPORT_RUN: "" })).toBe("backlog_ops_export_run");
  expect(on("drain-execute", { BACKLOG_OPS_EXPORT_RUN: DRY })).toBe("backlog_ops_bindings");
  expect(on("drain-execute", { BACKLOG_OPS_CONFIRMATION: "" })).toBe("backlog_ops_confirmation");
  expect(on("drain-execute", { BACKLOG_OPS_CONFIRMATION: `DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL}` })).toBe("backlog_ops_confirmation");
  expect(on("drain-execute", { BACKLOG_OPS_CONFIRMATION: `drain-execute ${sha} DRY ${DRY} BACKFILL ${BACKFILL} EXPORT ${EXPORT}` })).toBe("backlog_ops_confirmation");
  expect(backlogOpsDispatch(dispatchEnv("drain-execute"), true).confirmation).toBe(`DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} EXPORT ${EXPORT}`);
  expect(on("drain-dry", { BACKLOG_OPS_DRY_RUN: DRY })).toBe("backlog_ops_dry_run");
  expect(on("export-dry", { BACKLOG_OPS_CONFIRMATION: "EXPORT-DRY" })).toBe("backlog_ops_confirmation");
});

test("max_objects: drain modes only, a positive bounded integer", () => {
  const on = (mode: BacklogOpsMode, v: string) => codeSync(() => backlogOpsDispatch(dispatchEnv(mode, { BACKLOG_OPS_MAX_OBJECTS: v }), true));
  expect(on("drain-dry", "5000")).toBeNull();
  expect(on("drain-execute", "1000000")).toBeNull();
  for (const v of ["0", "-1", "1e3", "1000001", "abc", " 5"]) expect(on("drain-dry", v)).toBe("backlog_ops_max_objects");
  expect(on("backfill-dry", "10")).toBe("backlog_ops_max_objects");
  expect(on("export-execute", "10")).toBe("backlog_ops_max_objects");
});

test("slots_read: backfill modes only, empty or heap (default, unchanged argv) or org (--slots-by-org)", () => {
  const t = backlogOpsTarget(target);
  const on = (mode: BacklogOpsMode, v: string) => codeSync(() => backlogOpsDispatch(dispatchEnv(mode, { BACKLOG_OPS_SLOTS_READ: v }), true));
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m.startsWith("backfill-"))) {
    for (const v of ["", "heap", "org"]) expect(on(mode, v)).toBeNull();
    for (const v of ["ORG", "index", " org", "org "]) expect(on(mode, v)).toBe("backlog_ops_slots_read");
    const since = mode.startsWith("backfill-catchup-") ? SINCE : null;
    const base = backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv(mode), true), t, undefined, since).args;
    const heap = backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv(mode, { BACKLOG_OPS_SLOTS_READ: "heap" }), true), t, undefined, since).args;
    const org = backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv(mode, { BACKLOG_OPS_SLOTS_READ: "org" }), true), t, undefined, since).args;
    expect(heap).toEqual(base);
    expect(base).not.toContain("--slots-by-org");
    expect(org.filter((a) => a === "--slots-by-org").length).toBe(1);
    expect(org.filter((a) => a !== "--slots-by-org")).toEqual(base);
  }
  for (const mode of ["export-dry", "export-execute", "drain-dry", "drain-execute", "presence-dry"] as BacklogOpsMode[]) {
    expect(on(mode, "org")).toBe("backlog_ops_slots_read");
    expect(on(mode, "")).toBeNull();
  }
});

test("slot_pace_ms: backfill modes with slots_read=org only, digits 0..5000; empty or 0 leaves the argv unchanged", () => {
  const t = backlogOpsTarget(target);
  const on = (mode: BacklogOpsMode, extra: Record<string, string>) => codeSync(() => backlogOpsDispatch(dispatchEnv(mode, extra), true));
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m.startsWith("backfill-"))) {
    const org = { BACKLOG_OPS_SLOTS_READ: "org" };
    for (const v of ["", "0", "1", "250", "5000"]) expect(on(mode, { ...org, BACKLOG_OPS_SLOT_PACE_MS: v })).toBeNull();
    for (const v of ["5001", "-1", "+5", "05", "1.5", "1e3", " 5", "5 ", "abc", "10000"]) expect(on(mode, { ...org, BACKLOG_OPS_SLOT_PACE_MS: v })).toBe("backlog_ops_slot_pace_ms");
    // Never without slots_read=org (empty or heap).
    for (const slots of ["", "heap"]) for (const v of ["0", "100"]) expect(on(mode, { BACKLOG_OPS_SLOTS_READ: slots, BACKLOG_OPS_SLOT_PACE_MS: v })).toBe("backlog_ops_slot_pace_ms");
    const since = mode.startsWith("backfill-catchup-") ? SINCE : null;
    const args = (extra: Record<string, string>) => backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv(mode, extra), true), t, undefined, since).args;
    const base = args(org);
    expect(backlogOpsDispatch(dispatchEnv(mode, org), true).slotPaceMs).toBeNull();
    expect(args({ ...org, BACKLOG_OPS_SLOT_PACE_MS: "" })).toEqual(base);
    expect(args({ ...org, BACKLOG_OPS_SLOT_PACE_MS: "0" })).toEqual(base);
    expect(base).not.toContain("--slot-pace-ms");
    const paced = args({ ...org, BACKLOG_OPS_SLOT_PACE_MS: "250" });
    const at = paced.indexOf("--slot-pace-ms");
    expect(paced.slice(at, at + 2)).toEqual(["--slot-pace-ms", "250"]);
    expect(paced.filter((a) => a === "--slot-pace-ms").length).toBe(1);
    expect([...paced.slice(0, at), ...paced.slice(at + 2)]).toEqual(base);
    // Default argv (no slots input at all) byte-identical and without either flag.
    expect(args({})).not.toContain("--slot-pace-ms");
  }
  for (const mode of ["export-dry", "export-execute", "drain-dry", "drain-execute", "presence-dry"] as BacklogOpsMode[]) {
    expect(on(mode, { BACKLOG_OPS_SLOT_PACE_MS: "100" })).toBe("backlog_ops_slot_pace_ms");
    expect(on(mode, { BACKLOG_OPS_SLOT_PACE_MS: "" })).toBeNull();
  }
});

test("backfill argv: literal, recorded from the code before slot_pace_ms (default and slots_read=org unchanged)", () => {
  const t = backlogOpsTarget(target), scope = { orgs: ["org-a", "org-b"], id: "x" };
  const base = ["--dry-run", "--bucket", "96bulls-aws-sessions-prod-transcripts-000000000000", "--region", "us-east-1",
    "--page-size", "5000", "--row-page-size", "20000", "--statement-timeout-ms", "600000", "--concurrency", "8"];
  const spec = (extra: Record<string, string>) => backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv("backfill-dry", extra), true), t, scope);
  expect(spec({})).toEqual({ script: "scripts/upload-fence-backfill.ts", args: [...base, "--org", "org-a", "--org", "org-b"], needsDb: true });
  expect(spec({ BACKLOG_OPS_SLOTS_READ: "org" }).args).toEqual([...base, "--slots-by-org", "--org", "org-a", "--org", "org-b"]);
  expect(spec({ BACKLOG_OPS_SLOTS_READ: "org", BACKLOG_OPS_SLOT_PACE_MS: "0" }).args).toEqual([...base, "--slots-by-org", "--org", "org-a", "--org", "org-b"]);
  expect(spec({ BACKLOG_OPS_SLOTS_READ: "org", BACKLOG_OPS_SLOT_PACE_MS: "500" }).args)
    .toEqual([...base, "--slots-by-org", "--slot-pace-ms", "500", "--org", "org-a", "--org", "org-b"]);
});

// ---- target and argv ----

test("target variables are shape-checked: key in region, roles in the key's account and distinct", () => {
  expect(codeSync(() => backlogOpsTarget(target))).toBeNull();
  expect(codeSync(() => backlogOpsTarget({ ...target, BACKLOG_OPS_BUCKET: "s3://x" }))).toBe("backlog_ops_target_bucket");
  expect(codeSync(() => backlogOpsTarget({ ...target, BACKLOG_OPS_REGION: "east" }))).toBe("backlog_ops_target_region");
  expect(codeSync(() => backlogOpsTarget({ ...target, BACKLOG_OPS_KMS_KEY_ARN: "alias/transcripts" }))).toBe("backlog_ops_target_kms");
  expect(codeSync(() => backlogOpsTarget({ ...target, BACKLOG_OPS_REGION: "us-west-2" }))).toBe("backlog_ops_target_kms");
  expect(codeSync(() => backlogOpsTarget({ ...target, BACKLOG_OPS_DRY_ROLE_ARN: target.BACKLOG_OPS_EXECUTE_ROLE_ARN }))).toBe("backlog_ops_target_roles");
  expect(codeSync(() => backlogOpsTarget({ ...target, BACKLOG_OPS_EXECUTE_ROLE_ARN: "arn:aws:iam::111111111111:role/x" }))).toBe("backlog_ops_target_roles");
  expect(codeSync(() => backlogOpsTarget({ ...target, BACKLOG_OPS_DRY_ROLE_ARN: "" }))).toBe("backlog_ops_target_roles");
});

test("argv is fixed: no org unless scoped, never a checkpoint or start key; dry runs omit the key; execute names it; drain gets no database", () => {
  const t = backlogOpsTarget(target);
  // presence-dry's argv has its own test (session-presence.test.ts); the marker's and admission-quiet's too (scoped only, below).
  for (const mode of BACKLOG_OPS_MODES.filter((m) => !m.startsWith("presence-") && !m.startsWith("marker-") && !m.startsWith("verify-") && !m.startsWith("admission-"))) {
    const d = backlogOpsDispatch(dispatchEnv(mode, mode.startsWith("drain") ? { BACKLOG_OPS_MAX_OBJECTS: "500" } : {}), true);
    const spec = backlogOpsToolArgs(d, t, undefined, mode.startsWith("backfill-catchup-") ? SINCE : null);
    const exec = mode.endsWith("-execute");
    expect(spec.args[0]).toBe(exec ? "--execute" : "--dry-run");
    expect(spec.args.includes("--kms-key-arn")).toBe(exec);
    for (const flag of ["--checkpoint-file", "--start-after", "--org", "--assume-empty-fence"]) expect(spec.args).not.toContain(flag);
    expect(spec.needsDb).toBe(!mode.startsWith("drain"));
    expect(spec.args.includes("--max-objects")).toBe(mode.startsWith("drain"));
    const timeout = spec.args.indexOf("--statement-timeout-ms");
    expect(timeout >= 0).toBe(!mode.startsWith("drain"));
    if (timeout >= 0) expect(spec.args.slice(timeout, timeout + 2)).toEqual(["--statement-timeout-ms", "600000"]);
    expect(spec.args.includes("--page-size")).toBe(!mode.startsWith("drain"));
    if (mode.startsWith("export")) {
      expect(spec.args.slice(spec.args.indexOf("--page-size"), spec.args.indexOf("--page-size") + 2)).toEqual(["--page-size", "100"]);
      expect(spec.args.slice(spec.args.indexOf("--concurrency"), spec.args.indexOf("--concurrency") + 2)).toEqual(["--concurrency", "16"]);
    }
    if (mode.startsWith("backfill")) {
      expect(spec.args.slice(spec.args.indexOf("--page-size"), spec.args.indexOf("--page-size") + 2)).toEqual(["--page-size", "5000"]);
      expect(spec.args.slice(spec.args.indexOf("--row-page-size"), spec.args.indexOf("--row-page-size") + 2)).toEqual(["--row-page-size", "20000"]);
      expect(spec.args.slice(spec.args.indexOf("--concurrency"), spec.args.indexOf("--concurrency") + 2)).toEqual(["--concurrency", "8"]);
    }
    expect(backlogOpsRole(d, t)).toBe(exec ? t.executeRoleArn : t.dryRoleArn);
    // Only a refresh or a catch-up names sections: a refresh exactly fences and ownership, never revisions.
    const section = spec.args.indexOf("--section");
    expect(section >= 0).toBe(mode.startsWith("backfill-refresh-") || mode.startsWith("backfill-catchup-"));
    expect(spec.args.includes("--revisions-since-ms")).toBe(mode.startsWith("backfill-catchup-"));
    expect(spec.args.includes("--slots-by-org")).toBe(false); // opt-in only (slots_read=org)
    expect(spec.args.includes("--slot-pace-ms")).toBe(false); // opt-in only (slot_pace_ms)
    if (mode.startsWith("backfill-catchup-")) {
      expect(spec.args.slice(section, section + 8)).toEqual(["--section", "fences", "--section", "ownership", "--section", "revisions", "--revisions-since-ms", String(SINCE)]);
      expect(spec.script).toBe("scripts/upload-fence-backfill.ts");
    } else if (section >= 0) {
      expect(spec.args.slice(section, section + 4)).toEqual(["--section", "fences", "--section", "ownership"]);
      expect(spec.args.filter((a) => a === "--section").length).toBe(2);
      expect(spec.args).not.toContain("revisions");
      expect(spec.script).toBe("scripts/upload-fence-backfill.ts");
    }
  }
});

const SINCE = 1_700_000_000_000 - BACKLOG_OPS_CATCHUP_MARGIN_MS;
/** An admission-quiet stop_at (epoch ms), as backlogOpsStopAtFromReadback derives it. */
const STOP_AT = 1_700_000_000_000;
const ORG1 = "11111111-2222-4333-8444-555555555555", ORG2 = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";

test("org scope: BACKLOG_OPS_ORGS, lowercase UUIDs only; an id (never an org) for receipts; --org per org for every tool", () => {
  expect(backlogOpsScope({})).toEqual({ orgs: null, id: "all" });
  expect(backlogOpsScope({ BACKLOG_OPS_ORGS: " " })).toEqual({ orgs: null, id: "all" });
  const one = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 });
  expect(one.orgs).toEqual([ORG1]);
  expect(one.id).toMatch(/^orgs_[0-9a-f]{32}$/);
  expect(one.id).not.toContain(ORG1.slice(0, 8));
  expect(backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG2},${ORG1}` })).toEqual(backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG1},${ORG2}` }));
  expect(backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG1},${ORG2}` }).id).not.toBe(one.id);
  for (const bad of [ORG2.toUpperCase(), `${ORG1}, ${ORG2}`, `${ORG1},`, `${ORG1},${ORG1}`, "org-a", "../x", `${ORG1};${ORG2}`,
    Array.from({ length: 65 }, (_, i) => `${String(i).padStart(8, "0")}-2222-4333-8444-555555555555`).join(",")])
    expect(codeSync(() => backlogOpsScope({ BACKLOG_OPS_ORGS: bad }))).toBe("backlog_ops_scope");
  const t = backlogOpsTarget(target);
  for (const mode of BACKLOG_OPS_MODES) {
    const d = backlogOpsDispatch(dispatchEnv(mode), true);
    const since = mode.startsWith("backfill-catchup-") ? SINCE : null, created = mode.startsWith("marker-") ? CREATED : null;
    const stopAt = mode === "admission-quiet-dry" ? STOP_AT : null;
    // The marker takes exactly one org (its own test below); every other tool one --org per org.
    if (mode.startsWith("marker-")) {
      expect(backlogOpsToolArgs(d, t, backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG2},${ORG1}` }), since, null, created).args.slice(-4))
        .toEqual(["--org", ORG1, "--org", ORG2]);
      expect(backlogOpsToolArgs(d, t, backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }), since, null, created).args.slice(-2)).toEqual(["--org", ORG1]);
    } else {
      const args = backlogOpsToolArgs(d, t, backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG2},${ORG1}` }), since, null, created, stopAt).args;
      expect(args.slice(-4)).toEqual(["--org", ORG1, "--org", ORG2]);
    }
    // The marker and admission-quiet are scoped only: an unscoped run refuses before any credential.
    if (mode.startsWith("marker-")) expect(codeSync(() => backlogOpsToolArgs(d, t, backlogOpsScope({}), since, null, created))).toBe("backlog_ops_marker_scope");
    else if (mode === "admission-quiet-dry") expect(codeSync(() => backlogOpsToolArgs(d, t, backlogOpsScope({}), null, null, null, stopAt))).toBe("backlog_ops_admission_scope");
    else expect(backlogOpsToolArgs(d, t, backlogOpsScope({}), since).args).not.toContain("--org");
  }
});

// ---- receipts ----

test("receipts are counts only: an id, key or URL anywhere refuses", () => {
  expect(countsOnly({ mode: "execute", orgs: { incomplete: 0 }, gated: { authority_off: 3 }, stopped: "complete", ok: true })).toBeTruthy();
  for (const bad of [
    { org: "11111111-2222-4333-8444-555555555555" }, { key: "96bulls/x/v1/ws=y" }, { url: "postgresql://u:p@h/d" },
    { message: "Something Failed" }, { list: [1, 2] }, { "Org-Id": 1 }, { n: Number.NaN },
  ]) expect(codeSync(() => countsOnly(bad))).toMatch(/^backlog_ops_receipt_/);
  const d = backlogOpsDispatch(dispatchEnv("drain-dry"));
  expect(backlogOpsReceipt(d, "9", 0, "progress\n{\"mode\":\"dry_run\",\"listed\":4}\n").summary).toEqual({ mode: "dry_run", listed: 4 });
  expect(backlogOpsReceipt(d, "9", 1, "").summary).toEqual({ refused: "no_summary" });
  expect(backlogOpsReceipt(d, "9", 1, "not json").summary).toEqual({ refused: "summary_unparsed" });
  expect(codeSync(() => backlogOpsReceipt(d, "9", 0, JSON.stringify({ watermark: "96bulls/org/x" })))).toBe("backlog_ops_receipt_string");
});

const receipt = (mode: BacklogOpsMode, run: string, summary: unknown, exitCode = 0) =>
  JSON.stringify({ contract: BACKLOG_OPS_RECEIPT_CONTRACT, mode, sha, run, exitCode, summary });
const backfillOk = { mode: "execute", sections: { fences: "complete", ownership: "complete", revisions: "complete" } };
const exportOk = { mode: "execute", failed: 0, fence_late: 0, orgs: { complete: 3, would_complete: 0, already_complete: 0, incomplete: 0 } };

test("bound receipts: mode, sha, run, exit 0; backfill complete; export failed = fence_late = incomplete = 0", () => {
  const ok = (raw: string, mode: BacklogOpsMode, run: string) => codeSync(() => checkBoundReceipt(raw, { mode, sha, run }));
  expect(ok(receipt("backfill-execute", BACKFILL, backfillOk), "backfill-execute", BACKFILL)).toBeNull();
  expect(ok(receipt("export-execute", EXPORT, exportOk), "export-execute", EXPORT)).toBeNull();
  expect(ok(receipt("drain-dry", DRY, { mode: "dry_run", listed: 10 }), "drain-dry", DRY)).toBeNull();
  expect(ok(receipt("backfill-execute", BACKFILL, { ...backfillOk, sections: { ...backfillOk.sections, revisions: "incomplete" } }), "backfill-execute", BACKFILL)).toBe("backlog_ops_backfill_incomplete");
  for (const bad of [{ failed: 1 }, { fence_late: 2 }, { orgs: { ...exportOk.orgs, incomplete: 1 } }])
    expect(ok(receipt("export-execute", EXPORT, { ...exportOk, ...bad }), "export-execute", EXPORT)).toBe("backlog_ops_export_not_ready");
  expect(ok(receipt("export-execute", EXPORT, exportOk, 1), "export-execute", EXPORT)).toBe("backlog_ops_bound_export_receipt");
  expect(ok(receipt("export-execute", "999", exportOk), "export-execute", EXPORT)).toBe("backlog_ops_bound_export_receipt");
  expect(ok(receipt("export-dry", EXPORT, { ...exportOk, mode: "dry_run" }), "export-execute", EXPORT)).toBe("backlog_ops_bound_export_receipt");
  expect(ok(receipt("export-execute", EXPORT, { ...exportOk, mode: "dry_run" }), "export-execute", EXPORT)).toBe("backlog_ops_bound_export_receipt");
  expect(ok(receipt("export-execute", EXPORT, { refused: "export_claim_sessions_gate_off" }), "export-execute", EXPORT)).toBe("backlog_ops_bound_export_refused");
  expect(ok("{", "export-execute", EXPORT)).toBe("backlog_ops_bound_export_receipt");
});

test("bound receipts carry the execute's scope: the dry run exactly; a backfill or export the same or unscoped", () => {
  const scoped = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }).id, other = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG2 }).id;
  const withScope = (raw: string, scope?: string) => JSON.stringify({ ...JSON.parse(raw), ...(scope === undefined ? {} : { scope }) });
  const ok = (raw: string, mode: BacklogOpsMode, run: string, scope: string, kind: "dry" | "backfill" | "export") =>
    codeSync(() => checkBoundReceipt(raw, { mode, sha, run, scope, kind }));
  const dry = receipt("drain-dry", DRY, { mode: "dry_run", listed: 1 });
  expect(ok(withScope(dry, scoped), "drain-dry", DRY, scoped, "dry")).toBeNull();
  expect(ok(withScope(dry, "all"), "drain-dry", DRY, scoped, "dry")).toBe("backlog_ops_bound_drain_scope");
  expect(ok(withScope(dry), "drain-dry", DRY, scoped, "dry")).toBe("backlog_ops_bound_drain_scope");
  expect(ok(withScope(dry, other), "drain-dry", DRY, scoped, "dry")).toBe("backlog_ops_bound_drain_scope");
  expect(ok(withScope(dry, scoped), "drain-dry", DRY, "all", "dry")).toBe("backlog_ops_bound_drain_scope");
  expect(ok(withScope(dry), "drain-dry", DRY, "all", "dry")).toBeNull(); // a receipt from before scoping is unscoped
  const bf = receipt("backfill-execute", BACKFILL, backfillOk);
  expect(ok(withScope(bf, "all"), "backfill-execute", BACKFILL, scoped, "backfill")).toBeNull();
  expect(ok(withScope(bf, scoped), "backfill-execute", BACKFILL, scoped, "backfill")).toBeNull();
  expect(ok(withScope(bf, other), "backfill-execute", BACKFILL, scoped, "backfill")).toBe("backlog_ops_bound_backfill_scope");
  expect(ok(withScope(bf, scoped), "backfill-execute", BACKFILL, "all", "backfill")).toBe("backlog_ops_bound_backfill_scope");
  expect(ok(withScope(bf, ORG1), "backfill-execute", BACKFILL, scoped, "backfill")).toBe("backlog_ops_bound_backfill_scope");
  const ex = receipt("export-execute", EXPORT, exportOk);
  expect(ok(withScope(ex, other), "export-execute", EXPORT, scoped, "export")).toBe("backlog_ops_bound_export_scope");
  const d = backlogOpsDispatch(dispatchEnv("drain-dry"));
  expect(backlogOpsReceipt(d, "9", 0, "{\"mode\":\"dry_run\",\"listed\":1}", scoped).scope).toBe(scoped);
  expect(backlogOpsReceipt(d, "9", 0, "{}").scope).toBe("all");
  expect(codeSync(() => backlogOpsReceipt(d, "9", 0, "{}", ORG1))).toBe("backlog_ops_scope");
});

test("the credential step binds every receipt to BACKLOG_OPS_ORGS's scope", () => {
  const scoped = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }).id;
  const env = { ...dispatchEnv("drain-execute"), RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_ORGS: ORG1 };
  const put = (raw: string, scope: string) => JSON.stringify({ ...JSON.parse(raw), scope });
  const files: Record<string, string> = {
    "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": put(receipt("drain-dry", DRY, { mode: "dry_run", listed: 1 }), scoped),
    "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json": put(receipt("backfill-execute", BACKFILL, backfillOk), scoped),
    "/tmp/rt/backlog-ops-bound/export/backlog-ops-receipt.json": put(receipt("export-execute", EXPORT, exportOk), scoped),
  };
  const read = (p: string) => files[p]!;
  const d = backlogOpsDispatch(env, true);
  expect(codeSync(() => checkBoundReceipts(env, d, read))).toBeNull();
  // The drain's BACKFILL needs EXACTLY the drain's scope: an unscoped (all-orgs) backfill never satisfies a scoped drain.
  const unscopedBackfill = { ...files, "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json": put(receipt("backfill-execute", BACKFILL, backfillOk), "all") };
  expect(codeSync(() => checkBoundReceipts(env, d, (p: string) => unscopedBackfill[p]!))).toBe("backlog_ops_bound_backfill_scope");
  // ... while an export-execute may still bind an unscoped backfill (export verdicts are per stage).
  const exEnv = { ...dispatchEnv("export-execute"), RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_ORGS: ORG1 };
  const exFiles: Record<string, string> = {
    "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": put(receipt("export-dry", DRY, { ...exportOk, mode: "dry_run" }), scoped),
    "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json": put(receipt("backfill-execute", BACKFILL, backfillOk), "all"),
  };
  expect(codeSync(() => checkBoundReceipts(exEnv, backlogOpsDispatch(exEnv, true), (p: string) => exFiles[p]!))).toBeNull();
  expect(codeSync(() => checkBoundReceipts({ ...env, BACKLOG_OPS_ORGS: "" }, d, read))).toBe("backlog_ops_bound_drain_scope");
  expect(codeSync(() => checkBoundReceipts({ ...env, BACKLOG_OPS_ORGS: ORG2 }, d, read))).toBe("backlog_ops_bound_drain_scope");
});

test("the credential step checks every bound receipt before any credential, from the downloaded paths", () => {
  const env = { ...dispatchEnv("drain-execute"), RUNNER_TEMP: "/tmp/rt" };
  const files: Record<string, string> = {
    "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": receipt("drain-dry", DRY, { mode: "dry_run", listed: 1 }),
    "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json": receipt("backfill-execute", BACKFILL, backfillOk),
    "/tmp/rt/backlog-ops-bound/export/backlog-ops-receipt.json": receipt("export-execute", EXPORT, exportOk),
  };
  const read = (p: string) => { if (!(p in files)) throw new Error("missing"); return files[p]!; };
  const d = backlogOpsDispatch(env, true);
  expect(codeSync(() => checkBoundReceipts(env, d, read))).toBeNull();
  delete files["/tmp/rt/backlog-ops-bound/export/backlog-ops-receipt.json"];
  expect(codeSync(() => checkBoundReceipts(env, d, read))).toBe("backlog_ops_bound_export_missing");
});

// ---- credentials ----

test("database URL: only the pinned release login, re-encoded with sslmode=verify-full alone; never for the drain", () => {
  const url = `postgresql://${P.owner}.${P.project}:p%40ss%2Fw0rd@${P.host}:${P.port}/${P.database}?sslmode=verify-full&channel_binding=require`;
  const out = new URL(toolDbUrl(url));
  expect([...out.searchParams.entries()]).toEqual([["sslmode", "verify-full"]]);
  expect(decodeURIComponent(out.password)).toBe("p@ss/w0rd");
  expect(out.hostname).toBe(P.host);
  expect(codeSync(() => toolDbUrl(url.replace(P.host, "db.example.supabase.co")))).toBe("release_connection");
  expect(codeSync(() => toolDbUrl(undefined))).toBe("release_connection");
  const env = { ...target, PATH: "/usr/bin", HOME: "/h", GITHUB_TOKEN: "ghs_x", SUPABASE_MIGRATION_OWNER_URL: url };
  const aws = { accessKeyId: "ASIAEXAMPLEEXAMPLE", secretAccessKey: "s", sessionToken: "t" };
  const drain = backlogOpsDispatch(dispatchEnv("drain-dry"));
  expect(codeSync(() => backlogOpsChildSpawn(env, drain, aws, "postgresql://x"))).toBe("backlog_ops_db_binding");
  const spawnDrain = backlogOpsChildSpawn(env, drain, aws, null);
  expect(spawnDrain.input).toBeNull();
  const backfill = backlogOpsDispatch(dispatchEnv("backfill-dry"));
  expect(codeSync(() => backlogOpsChildSpawn(env, backfill, aws, null))).toBe("backlog_ops_db_binding");
  const spawnBackfill = backlogOpsChildSpawn(env, backfill, aws, toolDbUrl(url));
  expect(Object.keys(JSON.parse(spawnBackfill.input!))).toEqual(["dbUrl"]);
  // Fixed argv, allowlisted env plus the session: never the GitHub token, the owner URL or a target variable.
  expect(Object.keys(spawnBackfill.env).sort()).toEqual(["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "HOME", "INGEST_LEDGER_HOME_GUARD", "PATH"]);
  expect([...BACKLOG_OPS_CHILD_ENV]).toEqual(["PATH", "HOME", "LANG", "TMPDIR"]);
  expect(spawnBackfill.args.join(" ")).not.toContain("postgresql");
  expect(spawnBackfill.args[0]).toEndWith("scripts/upload-fence-backfill.ts");
});

test("STS: the OIDC token is exchanged for the mode's role in memory; a bad response refuses", async () => {
  const calls: Array<{ url: string; body?: string }> = [];
  const xml = "<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId>" +
    `<SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`;
  const fetcher = (async (url: string, init?: RequestInit) => {
    calls.push({ url, body: init?.body?.toString() });
    if (url.startsWith("https://token.example/")) return new Response(JSON.stringify({ value: "a.b.c" }));
    return new Response(xml);
  }) as unknown as typeof fetch;
  const env = { ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x?api=1", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "req" };
  const creds = await assumeRole(env, target.BACKLOG_OPS_DRY_ROLE_ARN, "us-east-1", "backlog-ops-drain-dry-9", fetcher);
  expect(creds.accessKeyId).toBe("ASIAAAAAAAAAAAAAAAAA");
  expect(calls[0]!.url).toBe("https://token.example/x?api=1&audience=sts.amazonaws.com");
  expect(calls[1]!.url).toBe("https://sts.us-east-1.amazonaws.com/");
  const body = new URLSearchParams(calls[1]!.body);
  expect(body.get("Action")).toBe("AssumeRoleWithWebIdentity");
  expect(body.get("RoleArn")).toBe(target.BACKLOG_OPS_DRY_ROLE_ARN);
  expect(body.get("DurationSeconds")).toBe("21600");
  expect(await code(() => assumeRole({}, target.BACKLOG_OPS_DRY_ROLE_ARN, "us-east-1", "s", fetcher))).toBe("backlog_ops_oidc_unavailable");
  expect(codeSync(() => parseStsCredentials("<Error><Code>AccessDenied</Code></Error>"))).toBe("backlog_ops_sts_response");
});

test("STS: assumeRole refuses a session with too little time left (the expiry check is wired in)", async () => {
  const xml = (expiresAt: number) => "<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId>" +
    `<SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken><Expiration>${new Date(expiresAt).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`;
  const env = { ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x?api=1", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "req" };
  const fetcherFor = (expiresAt: number) => (async (url: string) =>
    url.startsWith("https://token.example/") ? new Response(JSON.stringify({ value: "a.b.c" })) : new Response(xml(expiresAt))) as unknown as typeof fetch;
  // Ten minutes left: assumeRole itself must refuse, not hand back credentials.
  expect(await code(() => assumeRole(env, target.BACKLOG_OPS_DRY_ROLE_ARN, "us-east-1", "s", fetcherFor(Date.now() + 10 * 60_000))))
    .toBe("backlog_ops_sts_expiration");
  const ok = await assumeRole(env, target.BACKLOG_OPS_DRY_ROLE_ARN, "us-east-1", "s", fetcherFor(Date.now() + 6 * 3600_000));
  expect(ok.accessKeyId).toBe("ASIAAAAAAAAAAAAAAAAA");
});

// ---- GitHub gate ----

function githubFixture(mode: BacklogOpsMode) {
  const actor = { id: P.dispatcher.id, login: P.dispatcher.login, type: "User" };
  const now = Date.now();
  const bound = (id: string, m: BacklogOpsMode, ageMs: number) => ({
    id: Number(id), head_sha: sha, head_branch: "main", event: "workflow_dispatch", path: BACKLOG_OPS_WORKFLOW, run_attempt: 1,
    status: "completed", conclusion: "success", actor: { ...actor }, triggering_actor: { ...actor },
    display_title: backlogOpsRunName(m, sha), created_at: new Date(now - ageMs).toISOString(),
  });
  return {
    mk: bound,
    ref: { object: { sha } },
    run: { id: 100, head_sha: sha, head_branch: "main", event: "workflow_dispatch", path: BACKLOG_OPS_WORKFLOW, run_attempt: 1,
      actor, triggering_actor: { ...actor }, display_title: backlogOpsRunName(mode, sha) },
    environment: { id: 7, name: backlogOpsEnvironment(mode), protection_rules: [{ type: "branch_policy" }] as any[] | undefined,
      deployment_branch_policy: { protected_branches: false, custom_branch_policies: true } },
    branches: { total_count: 1, branch_policies: [{ name: "main", type: "branch" }] },
    runs: { workflow_runs: [{ id: 10, head_sha: sha, head_branch: "main", event: "push", status: "completed", conclusion: "success", run_attempt: 1 }] },
    jobs: { total_count: 5, jobs: ["checks", "session-read-worker / worker", "real PostgreSQL 15", "real PostgreSQL 16", "real PostgreSQL 17"]
      .map((name) => ({ name, head_sha: sha, status: "completed", conclusion: "success" })) },
    approvals: [] as any[],
    bound: {
      // A marker mode binds a catch-up as BACKFILL, and its execute's DRY comes after that catch-up.
      [DRY]: bound(DRY, mode.replace(/-execute$/u, "-dry") as BacklogOpsMode, mode.startsWith("marker-") ? 3600_000 : 3 * 3600_000),
      [BACKFILL]: bound(BACKFILL, mode.startsWith("marker-") ? "backfill-catchup-execute" : "backfill-execute", 2 * 3600_000),
      [EXPORT]: bound(EXPORT, "export-execute", 3600_000),
      [FULL]: bound(FULL, "backfill-execute", 6 * 3600_000),
      // marker-execute's quiet observation: an admission-quiet-dry 10 min old (after the stop deploy, 2 h old).
      [QUIET]: bound(QUIET, "admission-quiet-dry", 600_000),
    } as Record<string, any>,
    artifacts: { [DRY]: 1, [BACKFILL]: 1, [EXPORT]: 1, [FULL]: 1, [QUIET]: 1 } as Record<string, number>,
    expired: false,
    artifactsTotalDelta: 0,
    // admission-quiet-dry's stop deploy: a deploy-private-ingest-worker deploy run 2 h old, done 10 min later, with
    // one readback artifact.
    stop: { id: Number(STOP), head_sha: STOP_SHA, head_branch: "main", event: "workflow_dispatch", path: BACKLOG_OPS_STOP_WORKFLOW, run_attempt: 1,
      status: "completed", conclusion: "success", actor: { ...actor }, triggering_actor: { ...actor },
      display_title: backlogOpsStopRunName(STOP_SHA), created_at: new Date(now - 2 * 3600_000).toISOString(),
      updated_at: new Date(now - 2 * 3600_000 + 600_000).toISOString() } as Record<string, any>,
    stopArtifacts: [{ name: BACKLOG_OPS_STOP_READBACK_ARTIFACT, expired: false }] as Array<{ name: string; expired: boolean }>,
    // deploy-private-ingest-worker runs created at or after the stop run (the stop run itself, and a later plan).
    stopLater: [{ id: Number(STOP), display_title: backlogOpsStopRunName(STOP_SHA), head_sha: STOP_SHA, status: "completed", conclusion: "success",
      created_at: new Date(now - 2 * 3600_000).toISOString() },
      { id: 700, display_title: `private-ingest plan ${STOP_SHA}`, head_sha: STOP_SHA, status: "completed", conclusion: "success",
        created_at: new Date(now - 3600_000).toISOString() }] as Array<Record<string, any>>,
  };
}
type Fixture = ReturnType<typeof githubFixture>;
const githubGet = (f: Fixture, seen: string[] = []) => async (path: string): Promise<any> => {
  seen.push(path);
  if (path.endsWith("/git/ref/heads/main")) return f.ref;
  if (path.endsWith("/actions/runs/100")) return f.run;
  if (path.endsWith("/actions/runs/100/approvals")) return f.approvals;
  if (path.includes("/actions/workflows/deploy-private-ingest-worker.yml/runs?")) return { total_count: f.stopLater.length, workflow_runs: f.stopLater };
  if (path.endsWith(`/actions/runs/${STOP}`)) return f.stop;
  if (path.endsWith(`/actions/runs/${STOP}/artifacts?per_page=100`)) return { total_count: f.stopArtifacts.length, artifacts: f.stopArtifacts };
  for (const id of [DRY, BACKFILL, EXPORT, FULL, QUIET]) {
    if (path.endsWith(`/actions/runs/${id}`)) return f.bound[id];
    if (path.endsWith(`/actions/runs/${id}/artifacts?per_page=100`))
      return { total_count: f.artifacts[id]! + f.artifactsTotalDelta,
        artifacts: Array.from({ length: f.artifacts[id]! }, () => ({ name: BACKLOG_OPS_RECEIPT_ARTIFACT, expired: f.expired })) };
  }
  if (path.endsWith("/environments/" + f.environment.name)) return f.environment;
  if (path.includes("deployment-branch-policies")) return f.branches;
  if (path.includes("/actions/workflows/")) return f.runs;
  if (path.includes("/runs/10/")) return f.jobs;
  throw new Error("unexpected " + path);
};
const context = {
  GITHUB_REPOSITORY: P.repository, GITHUB_REPOSITORY_ID: PRIVATE_INGEST_RELEASE.repositoryId, GITHUB_EVENT_NAME: "workflow_dispatch",
  GITHUB_REF: "refs/heads/main", GITHUB_SHA: sha, GITHUB_RUN_ATTEMPT: "1", GITHUB_RUN_ID: "100",
};
const gate = (mode: BacklogOpsMode, mutate: (f: Fixture) => void = () => {}, extra: Record<string, string> = {}, enabled = true, seen?: string[]) => {
  const f = githubFixture(mode);
  mutate(f);
  return code(() => backlogOpsGithubGate({ ...context, ...dispatchEnv(mode), ...extra }, githubGet(f, seen), true, { enabled }));
};

test("gate: every mode passes when enabled; executes refuse before any GitHub read while dormant", async () => {
  for (const mode of BACKLOG_OPS_MODES) expect(await gate(mode)).toBeNull();
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m.endsWith("-execute"))) {
    const seen: string[] = [];
    expect(await gate(mode, () => {}, {}, false, seen)).toBe("backlog_ops_dormant");
    expect(seen).toEqual([]);
  }
  expect(await gate("drain-dry", () => {}, {}, false)).toBeNull();
});

test("gate: context, main, run, environment, CI and approval refuse", async () => {
  const cases: Array<[BacklogOpsMode, (f: Fixture) => void, Record<string, string>, string]> = [
    ["drain-dry", (f) => { f.ref.object.sha = "b".repeat(40); }, {}, "backlog_ops_gate_main_moved"],
    ["drain-dry", () => {}, { GITHUB_SHA: "b".repeat(40) }, "backlog_ops_gate_context"],
    ["drain-dry", () => {}, { GITHUB_RUN_ATTEMPT: "2" }, "backlog_ops_gate_context"],
    ["drain-dry", () => {}, { GITHUB_REF: "refs/heads/dev" }, "backlog_ops_gate_context"],
    ["drain-dry", () => {}, { GITHUB_REPOSITORY_ID: "1" }, "backlog_ops_gate_context"],
    ["drain-dry", (f) => { f.run.actor.id = 42; }, {}, "backlog_ops_gate_run"],
    ["drain-dry", (f) => { f.run.triggering_actor.type = "Bot"; }, {}, "backlog_ops_gate_run"],
    ["drain-dry", (f) => { f.run.path = ".github/workflows/apply-session-schema.yml"; }, {}, "backlog_ops_gate_run"],
    ["drain-dry", (f) => { f.run.display_title = backlogOpsRunName("drain-execute", sha); }, {}, "backlog_ops_gate_run"],
    ["drain-dry", (f) => { f.environment.deployment_branch_policy.protected_branches = true; }, {}, "backlog_ops_gate_environment"],
    ["drain-dry", (f) => { f.branches.branch_policies.push({ name: "dev", type: "branch" }); f.branches.total_count = 2; }, {}, "backlog_ops_gate_environment_branch"],
    ["drain-dry", (f) => { f.runs.workflow_runs[0]!.conclusion = "failure"; }, {}, "backlog_ops_gate_ci"],
    ["drain-dry", (f) => { f.jobs.jobs[0]!.conclusion = "failure"; }, {}, "backlog_ops_gate_ci_jobs"],
    ["drain-dry", (f) => { f.environment.protection_rules!.push({ type: "required_reviewers", reviewers: [{ type: "User", reviewer: { type: "User", id: 5 } }] }); }, {}, "backlog_ops_gate_human_approval"],
    ["drain-dry", (f) => { f.environment.protection_rules = undefined; }, {}, "backlog_ops_gate_environment"],
    // A rejection recorded for this environment refuses even beside an approval.
    ["drain-dry", (f) => {
      f.environment.protection_rules!.push({ type: "required_reviewers", reviewers: [{ type: "User", reviewer: { type: "User", id: 5 } }] });
      const envs = [{ id: 7, name: BACKLOG_OPS_DRY_ENVIRONMENT }];
      f.approvals.push({ state: "approved", user: { type: "User", id: 5 }, environments: envs }, { state: "rejected", user: { type: "User", id: 6 }, environments: envs });
    }, {}, "backlog_ops_gate_human_rejected"],
  ];
  for (const [mode, mutate, extra, want] of cases) expect(await gate(mode, mutate, extra)).toBe(want);
});

test("gate: bound runs must be this workflow, this sha, success, attempt 1, the dispatcher, the right mode, fresh, one receipt", async () => {
  const cases: Array<[BacklogOpsMode, (f: Fixture) => void, string]> = [
    ["backfill-execute", (f) => { f.bound[DRY].conclusion = "failure"; }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.bound[DRY].status = "in_progress"; }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.bound[DRY].head_sha = "b".repeat(40); }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.bound[DRY].run_attempt = 2; }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.bound[DRY].path = ".github/workflows/index-prebuild-058000.yml"; }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.bound[DRY].actor.login = "relay-bot"; }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.bound[DRY].display_title = backlogOpsRunName("drain-dry", sha); }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.bound[DRY].created_at = new Date(Date.now() - 25 * 3600_000).toISOString(); }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.bound[DRY].created_at = new Date(Date.now() + 3600_000).toISOString(); }, "backlog_ops_gate_dry_run"],
    ["backfill-execute", (f) => { f.artifacts[DRY] = 0; }, "backlog_ops_gate_dry_artifact"],
    ["backfill-execute", (f) => { f.artifacts[DRY] = 2; }, "backlog_ops_gate_dry_artifact"],
    ["backfill-execute", (f) => { f.expired = true; }, "backlog_ops_gate_dry_artifact"],
    // A truncated artifact listing (total_count above the page) refuses.
    ["backfill-execute", (f) => { f.artifactsTotalDelta = 1; }, "backlog_ops_gate_dry_artifact"],
    ["export-execute", (f) => { f.bound[BACKFILL].display_title = backlogOpsRunName("backfill-dry", sha); }, "backlog_ops_gate_backfill_run"],
    ["drain-execute", (f) => { f.bound[EXPORT].display_title = backlogOpsRunName("export-dry", sha); }, "backlog_ops_gate_export_run"],
    // The drain's backfill must be fresh (3 h), and its export after it.
    ["drain-execute", (f) => { f.bound[BACKFILL].created_at = new Date(Date.now() - 4 * 3600_000).toISOString(); }, "backlog_ops_gate_backfill_run"],
    ["drain-execute", (f) => { f.bound[EXPORT].created_at = new Date(Date.now() - 2.5 * 3600_000).toISOString(); }, "backlog_ops_gate_order"],
  ];
  for (const [mode, mutate, want] of cases) expect(await gate(mode, mutate)).toBe(want);
  // The same 4 h old backfill is fine for an export (24 h window).
  expect(await gate("export-execute", (f) => { f.bound[BACKFILL].created_at = new Date(Date.now() - 4 * 3600_000).toISOString(); })).toBeNull();
});

// ---- workflow shape ----

test("presence argv is pinned exactly: dry run, the 60 s statement timeout, the 180 s budget, then the scope's orgs", () => {
  const t = backlogOpsTarget(target);
  const d = backlogOpsDispatch(dispatchEnv("presence-dry"), true);
  expect(backlogOpsToolArgs(d, t)).toEqual({ script: "scripts/session-presence.ts",
    args: ["--dry-run", "--statement-timeout-ms", "60000", "--total-budget-ms", "180000"], needsDb: true });
  const o1 = "00000000-0000-4000-8000-000000000001", o2 = "00000000-0000-4000-8000-000000000002";
  expect(backlogOpsToolArgs(d, t, { orgs: [o1, o2], id: "x" })).toEqual({ script: "scripts/session-presence.ts",
    args: ["--dry-run", "--statement-timeout-ms", "60000", "--total-budget-ms", "180000", "--org", o1, "--org", o2], needsDb: true });
  expect(backlogOpsRole(d, t)).toBe(t.dryRoleArn);
});

test("workflow: the proof job runs the presence tests, and every presence file is in both path filters", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../" + BACKLOG_OPS_WORKFLOW, import.meta.url)), "utf8");
  const lines = yml.split("\n");
  /** The list items directly under `<indent><key>:` after the line `<parent>` (comments skipped). */
  const listAfter = (parent: string, key: string) => {
    const from = lines.indexOf(parent);
    expect(from).toBeGreaterThanOrEqual(0);
    const k = lines.indexOf(key, from);
    expect(k).toBeGreaterThan(from);
    const items: string[] = [];
    for (const l of lines.slice(k + 1)) {
      if (l.trimStart().startsWith("#")) continue;
      const m = /^      - (\S+)$/u.exec(l);
      if (!m) break;
      items.push(m[1]!);
    }
    return items;
  };
  const presenceFiles = ["scripts/session-presence.ts", "src/session-ingest/session-presence.ts", "src/session-ingest/__tests__/session-presence*"];
  for (const parent of ["  pull_request:", "  push:"]) {
    const paths = listAfter(parent, "    paths:");
    expect(paths).toContain(BACKLOG_OPS_WORKFLOW);
    for (const f of presenceFiles) expect(paths).toContain(f);
  }
  // The proof job (push / pull_request only) runs both presence test files in a step, uncommented.
  const start = lines.indexOf("  proof:"), end = lines.findIndex((l, i) => i > start && /^  [a-z#]/u.test(l));
  expect(start).toBeGreaterThanOrEqual(0);
  const proof = lines.slice(start, end).filter((l) => !l.trimStart().startsWith("#"));
  expect(proof).toContain("    if: github.event_name != 'workflow_dispatch'");
  const step = proof.findIndex((l) => l === "      - name: Session presence counts and no-id-leak tests (in-process PGlite, no credentials)");
  expect(step).toBeGreaterThan(0);
  expect(proof.slice(step + 1, step + 4)).toEqual([
    "        run: |",
    "          bun test --timeout 300000 ./src/session-ingest/__tests__/session-presence.test.ts",
    "          bun test --timeout 300000 ./src/session-ingest/__tests__/session-presence.pglite.test.ts",
  ]);
  expect(proof).toContain("        run: bun test --timeout 120000 ./src/session-ingest/__tests__/backlog-ops.test.ts");
});

test("workflow: dispatch inputs, gates, one credential step, OIDC, protected vars, counts-only receipt, one op at a time", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../" + BACKLOG_OPS_WORKFLOW, import.meta.url)), "utf8");
  const code_ = yml.split("\n").filter((l) => !l.trimStart().startsWith("#")).join("\n");
  expect(yml).toContain("options: [backfill-dry, backfill-execute, export-dry, export-execute, drain-dry, drain-execute, presence-dry, backfill-refresh-dry, backfill-refresh-execute, backfill-catchup-dry, backfill-catchup-execute, marker-dry, marker-execute, verify-dry, admission-quiet-dry]");
  // The FULL binding: an input, its env, and its receipt downloaded (drain-execute with FULL, a catch-up) before the tool step.
  expect(yml).toContain("BACKLOG_OPS_FULL_BACKFILL_RUN: ${{ inputs.full_backfill_run }}");
  expect(yml).toContain("BACKLOG_OPS_SLOTS_READ: ${{ inputs.slots_read }}");
  expect(yml).toContain("BACKLOG_OPS_SLOT_PACE_MS: ${{ inputs.slot_pace_ms }}");
  expect(yml).toMatch(/\n      slot_pace_ms:\n        description: [^\n]+\n        type: string\n        default: ""\n/u);
  expect(yml).toContain("if: (inputs.mode == 'drain-execute' || startsWith(inputs.mode, 'backfill-catchup-') || startsWith(inputs.mode, 'marker-')) && inputs.full_backfill_run != ''");
  expect(yml).toContain("if: inputs.mode == 'export-execute' || inputs.mode == 'drain-execute' || (startsWith(inputs.mode, 'marker-') && inputs.backfill_run != '')");
  // The catch-up's t: the recheck gate step's output, handed only to the tool step; never a dispatch input.
  expect(yml).toContain("        id: recheck\n");
  expect(yml).toContain("BACKLOG_OPS_REVISIONS_SINCE_MS: ${{ steps.recheck.outputs.revisions_since_ms }}");
  expect(code_.match(/revisions_since_ms/g)?.length).toBe(1);
  expect(yml).not.toContain("inputs.revisions_since");
  expect(yml.indexOf("id: recheck")).toBeLessThan(yml.indexOf("run: bun scripts/backlog-ops.ts"));
  expect(yml).toContain("run-id: ${{ inputs.full_backfill_run }}");
  expect(yml.indexOf("backlog-ops-bound/full")).toBeLessThan(yml.indexOf("run: bun scripts/backlog-ops.ts"));
  // The refresh's database secret: its mode starts with backfill-.
  expect("backfill-refresh-execute".startsWith("backfill-")).toBe(true);
  expect(yml).toContain("run-name: ${{ github.event_name == 'workflow_dispatch' && format('backlog ops {0} {1}', inputs.mode, inputs.sha)");
  expect(backlogOpsRunName("drain-dry", sha)).toBe(`backlog ops drain-dry ${sha}`);
  // Dispatches serialise with every guarded production operator on the owner database.
  expect(yml).toContain("group: ${{ github.event_name == 'workflow_dispatch' && 'guarded-session-schema-production'");
  expect(yml).not.toContain("guarded-backlog-ops-production");
  expect(yml).toContain("cancel-in-progress: false");
  expect(yml).toContain("github.repository_id == '1437714333' && github.ref == 'refs/heads/main'");
  expect(yml).toContain("bun scripts/backlog-ops-github.ts --approved");
  // The environment comes from the gate (derived from the mode), never a literal or an input.
  expect(yml).not.toContain('echo "environment=');
  expect(yml).toContain("name: ${{ needs.prerequisite-gate.outputs.environment }}");
  // Only the operate job may mint an OIDC token.
  expect(code_.match(/id-token: write/g)?.length).toBe(1);
  expect(yml).toContain("id-token: write");
  // Five secrets, all only in the one credential step: the owner URL (database tools only), the org scope (a
  // secret, never a variable, so this public repository's logs mask the org ids), presence-dry's session id, Path
  // B's allow-list (export and drain modes only) and admission-quiet-dry's read-only Cloudflare token. The re-arm
  // sweeper needs no org list, so no secret.
  expect(yml.match(/secrets\./g)?.length).toBe(5);
  expect(yml).toContain("BACKLOG_OPS_ORGS: ${{ secrets.BACKLOG_OPS_ORGS }}");
  expect(yml).not.toContain("vars.BACKLOG_OPS_ORGS");
  expect(yml).toContain("SUPABASE_MIGRATION_OWNER_URL: ${{ (startsWith(inputs.mode, 'backfill-') || startsWith(inputs.mode, 'export-') || startsWith(inputs.mode, 'marker-') || inputs.mode == 'presence-dry' || inputs.mode == 'admission-quiet-dry') && secrets.SUPABASE_MIGRATION_OWNER_URL || '' }}");
  expect(yml).toContain("SESSION_PRESENCE_SESSION: ${{ inputs.mode == 'presence-dry' && secrets.SESSION_PRESENCE_SESSION || '' }}");
  for (const v of ["BACKLOG_OPS_BUCKET", "BACKLOG_OPS_REGION", "BACKLOG_OPS_KMS_KEY_ARN", "BACKLOG_OPS_DRY_ROLE_ARN", "BACKLOG_OPS_EXECUTE_ROLE_ARN"])
    expect(yml).toContain(`${v}: \${{ vars.${v} }}`);
  expect(yml).not.toContain("configure-aws-credentials");
  expect(code_).not.toMatch(/checkpoint|start-after|--org/);
  expect(yml).toContain("name: backlog-ops-receipt");
  expect(yml).toContain("path: ${{ runner.temp }}/backlog-ops-out/backlog-ops-receipt.json");
  for (const kind of ["dry", "backfill", "full", "export", "stop"]) expect(yml).toContain(`path: \${{ runner.temp }}/backlog-ops-bound/${kind}`);
  // The proof job has no environment and no secret.
  const proof = yml.slice(yml.indexOf("  proof:"), yml.indexOf("  prerequisite-gate:"));
  expect(proof).not.toMatch(/^\s+environment:/m);
  expect(proof).not.toContain("secrets.");
});

test("environments: dry modes use the schema environment, every execute its own; the gate checks the mode's", async () => {
  for (const mode of BACKLOG_OPS_MODES)
    expect(backlogOpsEnvironment(mode)).toBe(mode.endsWith("-execute") ? BACKLOG_OPS_EXECUTE_ENVIRONMENT : BACKLOG_OPS_DRY_ENVIRONMENT);
  expect(BACKLOG_OPS_DRY_ENVIRONMENT).toBe(P.environment);
  expect(BACKLOG_OPS_EXECUTE_ENVIRONMENT).not.toBe(P.environment);
  for (const mode of BACKLOG_OPS_MODES) {
    const seen: string[] = [];
    expect(await gate(mode, () => {}, {}, true, seen)).toBeNull();
    expect(seen.some((p) => p.endsWith("/environments/" + backlogOpsEnvironment(mode)))).toBe(true);
    expect(seen.some((p) => p.endsWith("/environments/" + (mode.endsWith("-execute") ? BACKLOG_OPS_DRY_ENVIRONMENT : BACKLOG_OPS_EXECUTE_ENVIRONMENT)))).toBe(false);
  }
  // An execute whose protected environment is the schema one is refused (the fake only knows the wrong name).
  expect(await gate("drain-execute", (f) => { f.environment.name = BACKLOG_OPS_DRY_ENVIRONMENT; })).not.toBeNull();
  // The gate returns the environment the workflow's operate job must use.
  const f = githubFixture("export-execute");
  const r = await backlogOpsGithubGate({ ...context, ...dispatchEnv("export-execute") }, githubGet(f), false, { enabled: true });
  expect(r.environment).toBe(BACKLOG_OPS_EXECUTE_ENVIRONMENT);
});

test("STS expiration: the session must have at least the job's lifetime left", () => {
  const now = Date.parse("2026-11-13T18:00:00Z");
  expect(codeSync(() => checkStsExpiration("2026-11-14T00:00:00Z", now))).toBeNull();
  expect(codeSync(() => checkStsExpiration(new Date(now + BACKLOG_OPS_MIN_SESSION_REMAINING_MS - 1).toISOString(), now))).toBe("backlog_ops_sts_expiration");
  expect(codeSync(() => checkStsExpiration("2026-11-13T17:00:00Z", now))).toBe("backlog_ops_sts_expiration");
  expect(codeSync(() => checkStsExpiration("tomorrow", now))).toBe("backlog_ops_sts_expiration");
});

test("target: multi-region (mrk-) KMS key ids are accepted, other key-id shapes still refuse", () => {
  const mrk = { ...target, BACKLOG_OPS_KMS_KEY_ARN: "arn:aws:kms:us-east-1:000000000000:key/mrk-" + "0".repeat(32) };
  expect(codeSync(() => backlogOpsTarget(mrk))).toBeNull();
  expect(codeSync(() => backlogOpsTarget({ ...target, BACKLOG_OPS_KMS_KEY_ARN: "arn:aws:kms:us-east-1:000000000000:key/mrk-xyz" }))).toBe("backlog_ops_target_kms");
});

// ---- refresh: backfill-refresh-dry / backfill-refresh-execute, and the drain's FULL binding ----

const fingerprint = { revisions_count: 10, revisions_max_updated_ms: 1_700_000_000_000, revisions_hash: 55_555, ownership_count: 4, ownership_hash: 123_456_789,
  slots_owned_count: 7, slots_revision_sum: 21, slots_hash: 987_654_321 };
const fullOk = { ...backfillOk, fingerprint };
const refreshOk = { mode: "execute", sections: { fences: "complete", ownership: "complete", revisions: "not_run" }, fingerprint };
const drainFullEnv = (extra: Record<string, string> = {}) => dispatchEnv("drain-execute", {
  BACKLOG_OPS_FULL_BACKFILL_RUN: FULL,
  BACKLOG_OPS_CONFIRMATION: `DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} FULL ${FULL} EXPORT ${EXPORT}`, ...extra });

test("refresh dispatch: its own modes; FULL only on drain-execute; exact confirmations; dormant like every execute", () => {
  const ok = (env: Record<string, string>) => codeSync(() => backlogOpsDispatch(env, true));
  // backfill-refresh-execute binds only its own dry run; its confirmation names its own mode.
  const r = backlogOpsDispatch(dispatchEnv("backfill-refresh-execute"), true);
  expect(r.confirmation).toBe(`BACKFILL-REFRESH-EXECUTE ${sha} DRY ${DRY}`);
  expect(r.fullBackfillRun).toBeNull();
  expect(ok(dispatchEnv("backfill-refresh-execute", { BACKLOG_OPS_CONFIRMATION: `BACKFILL-EXECUTE ${sha} DRY ${DRY}` }))).toBe("backlog_ops_confirmation");
  expect(ok(dispatchEnv("backfill-refresh-execute", { BACKLOG_OPS_BACKFILL_RUN: BACKFILL }))).toBe("backlog_ops_backfill_run");
  expect(ok(dispatchEnv("backfill-refresh-dry", { BACKLOG_OPS_DRY_RUN: DRY }))).toBe("backlog_ops_dry_run");
  expect(codeSync(() => backlogOpsDispatch(dispatchEnv("backfill-refresh-execute"), false))).toBe("backlog_ops_dormant");
  // drain-execute with FULL.
  const d = backlogOpsDispatch(drainFullEnv(), true);
  expect(d.fullBackfillRun).toBe(FULL);
  expect(d.confirmation).toBe(`DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} FULL ${FULL} EXPORT ${EXPORT}`);
  // Confirmation mismatches: FULL left out, misplaced, a wrong id; or FULL typed without the input.
  for (const c of [`DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} EXPORT ${EXPORT}`,
    `DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} EXPORT ${EXPORT} FULL ${FULL}`,
    `DRAIN-EXECUTE ${sha} DRY ${DRY} FULL ${FULL} BACKFILL ${BACKFILL} EXPORT ${EXPORT}`,
    `DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} FULL 555 EXPORT ${EXPORT}`])
    expect(ok(drainFullEnv({ BACKLOG_OPS_CONFIRMATION: c }))).toBe("backlog_ops_confirmation");
  expect(ok(dispatchEnv("drain-execute", { BACKLOG_OPS_CONFIRMATION: `DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} FULL ${FULL} EXPORT ${EXPORT}` })))
    .toBe("backlog_ops_confirmation");
  // FULL anywhere else, malformed, or the same run as another binding.
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m !== "drain-execute" && m !== "presence-dry" && !m.startsWith("backfill-catchup-") && !m.startsWith("marker-")))
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_FULL_BACKFILL_RUN: FULL }))).toBe("backlog_ops_full_backfill_run");
  for (const bad of ["0", "abc", " 444", "4".repeat(21)]) expect(ok(drainFullEnv({ BACKLOG_OPS_FULL_BACKFILL_RUN: bad }))).toBe("backlog_ops_full_backfill_run");
  expect(ok(drainFullEnv({ BACKLOG_OPS_FULL_BACKFILL_RUN: BACKFILL }))).toBe("backlog_ops_bindings");
});

test("refresh bindings: a refresh's DRY is a refresh dry; the drain's BACKFILL is a refresh exactly when FULL is given", () => {
  const b = (env: Record<string, string>) => backlogOpsBindings(backlogOpsDispatch(env, true)).map((x) => [x.kind, x.mode, x.run]);
  expect(b(dispatchEnv("backfill-refresh-execute"))).toEqual([["dry", "backfill-refresh-dry", DRY]]);
  expect(b(dispatchEnv("backfill-execute"))).toEqual([["dry", "backfill-dry", DRY]]);
  expect(b(dispatchEnv("export-execute"))).toEqual([["dry", "export-dry", DRY], ["backfill", "backfill-execute", BACKFILL]]);
  expect(b(dispatchEnv("drain-execute"))).toEqual([["dry", "drain-dry", DRY], ["backfill", "backfill-execute", BACKFILL], ["export", "export-execute", EXPORT]]);
  expect(b(drainFullEnv())).toEqual([["dry", "drain-dry", DRY], ["backfill", "backfill-refresh-execute", BACKFILL],
    ["full", "backfill-execute", FULL], ["export", "export-execute", EXPORT]]);
  // A hand-built dispatch cannot bind FULL elsewhere.
  const exp = backlogOpsDispatch(dispatchEnv("export-execute"), true);
  expect(codeSync(() => backlogOpsBindings({ ...exp, fullBackfillRun: FULL }))).toBe("backlog_ops_full_backfill_run");
});

test("refresh receipts: revisions not_run accepted only for a refresh mode; a full run never stands in for one, nor the reverse", () => {
  const ok = (raw: string, mode: BacklogOpsMode, run: string) => codeSync(() => checkBoundReceipt(raw, { mode, sha, run, kind: "backfill" }));
  expect(ok(receipt("backfill-refresh-execute", BACKFILL, refreshOk), "backfill-refresh-execute", BACKFILL)).toBeNull();
  expect(ok(receipt("backfill-refresh-dry", DRY, { ...refreshOk, mode: "dry_run" }), "backfill-refresh-dry", DRY)).toBeNull();
  // A refresh receipt offered as a full binding (export-execute's BACKFILL, the drain's FULL): its mode differs.
  expect(ok(receipt("backfill-refresh-execute", FULL, refreshOk), "backfill-execute", FULL)).toBe("backlog_ops_bound_backfill_receipt");
  // A refresh-shaped summary under a full mode (revisions not_run): incomplete.
  expect(ok(receipt("backfill-execute", FULL, refreshOk), "backfill-execute", FULL)).toBe("backlog_ops_backfill_incomplete");
  expect(ok(receipt("backfill-dry", DRY, { ...refreshOk, mode: "dry_run" }), "backfill-dry", DRY)).toBe("backlog_ops_backfill_incomplete");
  // A full receipt offered as the refresh: its mode differs; relabelled, its revisions ran.
  expect(ok(receipt("backfill-execute", BACKFILL, fullOk), "backfill-refresh-execute", BACKFILL)).toBe("backlog_ops_bound_backfill_receipt");
  expect(ok(receipt("backfill-refresh-execute", BACKFILL, fullOk), "backfill-refresh-execute", BACKFILL)).toBe("backlog_ops_backfill_sections");
  // A refresh whose fences or ownership is incomplete.
  for (const k of ["fences", "ownership"])
    expect(ok(receipt("backfill-refresh-execute", BACKFILL, { ...refreshOk, sections: { ...refreshOk.sections, [k]: "incomplete" } }), "backfill-refresh-execute", BACKFILL))
      .toBe("backlog_ops_backfill_incomplete");
});

test("refresh fingerprints: equal passes; each field differing, missing, null or unsafe refuses backlog_ops_backfill_stale; same scope only", () => {
  const ok = (full: unknown, refresh: unknown) => codeSync(() => checkRefreshFingerprint(JSON.stringify(full), JSON.stringify(refresh)));
  const wrap = (summary: unknown, scope?: string) => ({ contract: BACKLOG_OPS_RECEIPT_CONTRACT, mode: "backfill-execute", sha, run: FULL, exitCode: 0, summary, ...(scope ? { scope } : {}) });
  expect(ok(wrap(fullOk), wrap(refreshOk))).toBeNull();
  expect(BACKLOG_OPS_FINGERPRINT_FIELDS.length).toBe(8);
  for (const k of BACKLOG_OPS_FINGERPRINT_FIELDS) {
    expect(ok(wrap(fullOk), wrap({ ...refreshOk, fingerprint: { ...fingerprint, [k]: fingerprint[k] + 1 } }))).toBe("backlog_ops_backfill_stale");
    const { [k]: _drop, ...without } = fingerprint;
    expect(ok(wrap({ ...fullOk, fingerprint: without }), wrap(refreshOk))).toBe("backlog_ops_backfill_stale");
    for (const bad of [null, -1, 1.5, 2 ** 53, "1"]) expect(ok(wrap(fullOk), wrap({ ...refreshOk, fingerprint: { ...fingerprint, [k]: bad } }))).toBe("backlog_ops_backfill_stale");
  }
  // Either receipt without a fingerprint (an older full run): stale, never passes.
  expect(ok(wrap(backfillOk), wrap(refreshOk))).toBe("backlog_ops_backfill_stale");
  expect(ok(wrap(fullOk), wrap({ ...refreshOk, fingerprint: undefined }))).toBe("backlog_ops_backfill_stale");
  expect(codeSync(() => checkRefreshFingerprint("{", JSON.stringify(wrap(refreshOk))))).toBe("backlog_ops_backfill_stale");
  // Different scopes are not comparable.
  const scoped = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }).id;
  expect(ok(wrap(fullOk, "all"), wrap(refreshOk, scoped))).toBe("backlog_ops_bound_full_scope");
  expect(ok(wrap(fullOk, scoped), wrap(refreshOk, scoped))).toBeNull();
});

test("the credential step checks FULL's receipt and the fingerprints before any credential, from the downloaded paths", () => {
  const env = { ...drainFullEnv(), RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE) };
  const bf = "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json", full = "/tmp/rt/backlog-ops-bound/full/backlog-ops-receipt.json";
  const files: Record<string, string | undefined> = {
    "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": receipt("drain-dry", DRY, { mode: "dry_run", listed: 1 }),
    [bf]: receipt("backfill-refresh-execute", BACKFILL, refreshOk),
    [full]: receipt("backfill-execute", FULL, fullOk),
    "/tmp/rt/backlog-ops-bound/export/backlog-ops-receipt.json": receipt("export-execute", EXPORT, exportOk),
  };
  const read = (p: string) => { const v = files[p]; if (v === undefined) throw new Error("missing"); return v; };
  const d = backlogOpsDispatch(env, true);
  expect(codeSync(() => checkBoundReceipts(env, d, read))).toBeNull();
  const swap = (path: string, raw: string | undefined) => {
    const old = files[path];
    files[path] = raw;
    const c = codeSync(() => checkBoundReceipts(env, d, read));
    files[path] = old;
    return c;
  };
  // Stale: the refresh saw other inputs.
  expect(swap(bf, receipt("backfill-refresh-execute", BACKFILL, { ...refreshOk, fingerprint: { ...fingerprint, slots_hash: 1 } }))).toBe("backlog_ops_backfill_stale");
  // FULL from before fingerprints.
  expect(swap(full, receipt("backfill-execute", FULL, backfillOk))).toBe("backlog_ops_backfill_stale");
  // A refresh offered as FULL; a full run offered as the refresh.
  expect(swap(full, receipt("backfill-refresh-execute", FULL, refreshOk))).toBe("backlog_ops_bound_backfill_receipt");
  expect(swap(bf, receipt("backfill-execute", BACKFILL, fullOk))).toBe("backlog_ops_bound_backfill_receipt");
  // FULL's receipt missing.
  expect(swap(full, undefined)).toBe("backlog_ops_bound_full_missing");
  // Without FULL, a refresh as the drain's BACKFILL is refused (that binding wants a full backfill-execute).
  const plain = { ...dispatchEnv("drain-execute"), RUNNER_TEMP: "/tmp/rt" };
  expect(codeSync(() => checkBoundReceipts(plain, backlogOpsDispatch(plain, true), read))).toBe("backlog_ops_bound_backfill_receipt");
});

const refreshFixture = (f: Fixture) => {
  f.bound[BACKFILL] = f.mk(BACKFILL, "backfill-refresh-execute", 2 * 3600_000);
  f.bound[FULL] = f.mk(FULL, "backfill-execute", 6 * 3600_000);
};
const hoursAgo = (h: number) => new Date(Date.now() - h * 3600_000).toISOString();

test("gate, drain-execute with FULL: a fresh refresh, a full run before it under 24 h, the export after the refresh", async () => {
  const g = (mutate: (f: Fixture) => void = () => {}) =>
    gate("drain-execute", (f) => { refreshFixture(f); mutate(f); }, drainFullEnv());
  expect(await g()).toBeNull();
  const seen: string[] = [];
  expect(await gate("drain-execute", refreshFixture, drainFullEnv(), true, seen)).toBeNull();
  expect(seen.some((p) => p.endsWith(`/actions/runs/${FULL}`))).toBe(true);
  expect(seen.some((p) => p.endsWith(`/actions/runs/${FULL}/artifacts?per_page=100`))).toBe(true);
  const cases: Array<[(f: Fixture) => void, string]> = [
    // The refresh older than 3 h.
    [(f) => { f.bound[BACKFILL].created_at = hoursAgo(3.1); }, "backlog_ops_gate_backfill_run"],
    // FULL older than 24 h.
    [(f) => { f.bound[FULL].created_at = hoursAgo(24.5); }, "backlog_ops_gate_full_run"],
    // FULL created after the refresh.
    [(f) => { f.bound[FULL].created_at = hoursAgo(1.5); }, "backlog_ops_gate_full_order"],
    // The export created before the refresh (although after FULL).
    [(f) => { f.bound[EXPORT].created_at = hoursAgo(2.5); }, "backlog_ops_gate_order"],
    // A refresh offered as FULL; a full run offered as the refresh.
    [(f) => { f.bound[FULL].display_title = backlogOpsRunName("backfill-refresh-execute", sha); }, "backlog_ops_gate_full_run"],
    [(f) => { f.bound[BACKFILL].display_title = backlogOpsRunName("backfill-execute", sha); }, "backlog_ops_gate_backfill_run"],
    // FULL not a clean first-attempt success by the dispatcher, at this sha, with one receipt.
    [(f) => { f.bound[FULL].conclusion = "failure"; }, "backlog_ops_gate_full_run"],
    [(f) => { f.bound[FULL].run_attempt = 2; }, "backlog_ops_gate_full_run"],
    [(f) => { f.bound[FULL].actor.login = "relay-bot"; }, "backlog_ops_gate_full_run"],
    [(f) => { f.bound[FULL].head_sha = "b".repeat(40); }, "backlog_ops_gate_full_run"],
    [(f) => { f.artifacts[FULL] = 0; }, "backlog_ops_gate_full_artifact"],
  ];
  for (const [mutate, want] of cases) expect(await g(mutate)).toBe(want);
});

test("gate: a refresh never satisfies a full-run binding, nor a full run a refresh binding", async () => {
  const asRefresh = (f: Fixture) => { f.bound[BACKFILL] = f.mk(BACKFILL, "backfill-refresh-execute", 2 * 3600_000); };
  // The drain without FULL, and export-execute: their BACKFILL must be a full backfill-execute.
  expect(await gate("drain-execute", asRefresh)).toBe("backlog_ops_gate_backfill_run");
  expect(await gate("export-execute", asRefresh)).toBe("backlog_ops_gate_backfill_run");
  // backfill-refresh-execute's DRY must be a refresh dry, and a full backfill-execute's a full one.
  expect(await gate("backfill-refresh-execute")).toBeNull();
  expect(await gate("backfill-refresh-execute", (f) => { f.bound[DRY].display_title = backlogOpsRunName("backfill-dry", sha); })).toBe("backlog_ops_gate_dry_run");
  expect(await gate("backfill-execute", (f) => { f.bound[DRY].display_title = backlogOpsRunName("backfill-refresh-dry", sha); })).toBe("backlog_ops_gate_dry_run");
  // The run's own title must name its own mode.
  expect(await gate("backfill-refresh-execute", (f) => { f.run.display_title = backlogOpsRunName("backfill-execute", sha); })).toBe("backlog_ops_gate_run");
  expect(backlogOpsRunName("backfill-refresh-execute", sha)).not.toBe(backlogOpsRunName("backfill-execute", sha));
});

// ---- catch-up: backfill-catchup-dry / backfill-catchup-execute (phase B of the two-phase cutover) ----

const sections3 = { fences: "complete", ownership: "complete", revisions: "complete" };
const catchupOk = { mode: "execute", sections: sections3, fences: { failed: 0 }, ownership: { failed: 0 }, revisions: { failed: 0 },
  fingerprint: { ...fingerprint, revisions_count: 99 }, revisions_since_ms: SINCE };
const drainCatchupEnv = (extra: Record<string, string> = {}) => ({ ...drainFullEnv(), BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE), ...extra });

test("catch-up dispatch: FULL required; the execute binds DRY and FULL with its exact confirmation; dormant like every execute", () => {
  const ok = (env: Record<string, string>) => codeSync(() => backlogOpsDispatch(env, true));
  const x = backlogOpsDispatch(dispatchEnv("backfill-catchup-execute"), true);
  expect(x.confirmation).toBe(`BACKFILL-CATCHUP-EXECUTE ${sha} DRY ${DRY} FULL ${FULL}`);
  expect([x.dryRun, x.fullBackfillRun, x.backfillRun, x.exportRun]).toEqual([DRY, FULL, null, null]);
  const dry = backlogOpsDispatch(dispatchEnv("backfill-catchup-dry"), true);
  expect([dry.dryRun, dry.fullBackfillRun, dry.confirmation]).toEqual([null, FULL, ""]);
  for (const mode of ["backfill-catchup-dry", "backfill-catchup-execute"] as const) {
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_FULL_BACKFILL_RUN: "" }))).toBe("backlog_ops_full_backfill_run");
    for (const bad of ["0", "abc", " 444"]) expect(ok(dispatchEnv(mode, { BACKLOG_OPS_FULL_BACKFILL_RUN: bad }))).toBe("backlog_ops_full_backfill_run");
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_BACKFILL_RUN: BACKFILL }))).toBe("backlog_ops_backfill_run");
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_MAX_OBJECTS: "5" }))).toBe("backlog_ops_max_objects");
  }
  for (const c of [`BACKFILL-CATCHUP-EXECUTE ${sha} DRY ${DRY}`, `BACKFILL-EXECUTE ${sha} DRY ${DRY} FULL ${FULL}`,
    `BACKFILL-CATCHUP-EXECUTE ${sha} FULL ${FULL} DRY ${DRY}`, `BACKFILL-CATCHUP-EXECUTE ${sha} DRY ${DRY} FULL 555`, `backfill-catchup-execute ${sha} DRY ${DRY} FULL ${FULL}`])
    expect(ok(dispatchEnv("backfill-catchup-execute", { BACKLOG_OPS_CONFIRMATION: c }))).toBe("backlog_ops_confirmation");
  expect(ok(dispatchEnv("backfill-catchup-execute", { BACKLOG_OPS_DRY_RUN: "" }))).toBe("backlog_ops_dry_run");
  expect(ok(dispatchEnv("backfill-catchup-execute", { BACKLOG_OPS_FULL_BACKFILL_RUN: DRY, BACKLOG_OPS_CONFIRMATION: `BACKFILL-CATCHUP-EXECUTE ${sha} DRY ${DRY} FULL ${DRY}` }))).toBe("backlog_ops_bindings");
  expect(ok(dispatchEnv("backfill-catchup-dry", { BACKLOG_OPS_DRY_RUN: DRY }))).toBe("backlog_ops_dry_run");
  expect(ok(dispatchEnv("backfill-catchup-dry", { BACKLOG_OPS_CONFIRMATION: `BACKFILL-CATCHUP-DRY ${sha} FULL ${FULL}` }))).toBe("backlog_ops_confirmation");
  expect(codeSync(() => backlogOpsDispatch(dispatchEnv("backfill-catchup-execute"), false))).toBe("backlog_ops_dormant");
  expect(backlogOpsEnvironment("backfill-catchup-execute")).toBe(BACKLOG_OPS_EXECUTE_ENVIRONMENT);
  expect(backlogOpsEnvironment("backfill-catchup-dry")).toBe(BACKLOG_OPS_DRY_ENVIRONMENT);
});

test("catch-up bindings: FULL a full backfill-execute; the execute's DRY a catch-up dry; the drain's BACKFILL with FULL a refresh or a catch-up", () => {
  const b = (env: Record<string, string>) => backlogOpsBindings(backlogOpsDispatch(env, true)).map((x) => [x.kind, x.mode, x.run, x.altMode ?? null]);
  expect(b(dispatchEnv("backfill-catchup-dry"))).toEqual([["full", "backfill-execute", FULL, null]]);
  expect(b(dispatchEnv("backfill-catchup-execute"))).toEqual([["dry", "backfill-catchup-dry", DRY, null], ["full", "backfill-execute", FULL, null]]);
  expect(b(drainFullEnv())[1]).toEqual(["backfill", "backfill-refresh-execute", BACKFILL, "backfill-catchup-execute"]);
  // Without FULL the drain's BACKFILL is a full run only; a hand-built catch-up without FULL refuses.
  expect(b(dispatchEnv("drain-execute"))[1]).toEqual(["backfill", "backfill-execute", BACKFILL, null]);
  const c = backlogOpsDispatch(dispatchEnv("backfill-catchup-dry"), true);
  expect(codeSync(() => backlogOpsBindings({ ...c, fullBackfillRun: null }))).toBe("backlog_ops_full_backfill_run");
});

test("catch-up t: BACKLOG_OPS_REVISIONS_SINCE_MS required (a past epoch ms) for a catch-up and a drain with FULL, refused elsewhere; argv carries it", () => {
  const now = 1_800_000_000_000;
  const since = (mode: BacklogOpsMode, v: string, env = dispatchEnv(mode)) =>
    codeSync(() => backlogOpsRevisionsSince({ BACKLOG_OPS_REVISIONS_SINCE_MS: v }, backlogOpsDispatch(env, true), now));
  for (const mode of ["backfill-catchup-dry", "backfill-catchup-execute"] as const) {
    expect(backlogOpsRevisionsSince({ BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE) }, backlogOpsDispatch(dispatchEnv(mode), true), now)).toBe(SINCE);
    for (const bad of ["", "0", "-1", "1.5", "1e12", " 1", String(now), String(now + 1), "99999999999999999"]) expect(since(mode, bad)).toBe("backlog_ops_revisions_since");
  }
  expect(since("drain-execute", String(SINCE), drainFullEnv())).toBeNull();
  expect(since("drain-execute", "", drainFullEnv())).toBe("backlog_ops_revisions_since");
  // A marker mode needs t too (its BACKFILL is a catch-up whose t the credential step checks).
  for (const mode of ["marker-dry", "marker-execute"] as const) {
    expect(backlogOpsRevisionsSince({ BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE) }, backlogOpsDispatch(dispatchEnv(mode), true), now)).toBe(SINCE);
    expect(since(mode, "")).toBe("backlog_ops_revisions_since");
  }
  for (const mode of BACKLOG_OPS_MODES.filter((m) => !m.startsWith("backfill-catchup-") && !m.startsWith("marker-"))) {
    expect(backlogOpsRevisionsSince({}, backlogOpsDispatch(dispatchEnv(mode), true), now)).toBeNull();
    expect(since(mode, String(SINCE))).toBe("backlog_ops_revisions_since");
  }
  // argv: a catch-up without t, or t on any other mode, refuses.
  const t = backlogOpsTarget(target);
  expect(codeSync(() => backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv("backfill-catchup-execute"), true), t))).toBe("backlog_ops_revisions_since");
  expect(codeSync(() => backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv("backfill-execute"), true), t, undefined, SINCE))).toBe("backlog_ops_revisions_since");
  expect(codeSync(() => backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv("backfill-refresh-execute"), true), t, undefined, SINCE))).toBe("backlog_ops_revisions_since");
  // The credential step's spawn reads t from its environment for a catch-up.
  const aws = { accessKeyId: "ASIAEXAMPLEEXAMPLE", secretAccessKey: "s", sessionToken: "t" };
  const cu = backlogOpsDispatch(dispatchEnv("backfill-catchup-execute"), true);
  const spawn = backlogOpsChildSpawn({ ...target, BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE) }, cu, aws, "postgresql://x");
  expect(spawn.args.slice(spawn.args.indexOf("--revisions-since-ms"), spawn.args.indexOf("--revisions-since-ms") + 2)).toEqual(["--revisions-since-ms", String(SINCE)]);
  expect(Object.keys(spawn.env)).not.toContain("BACKLOG_OPS_REVISIONS_SINCE_MS");
  expect(codeSync(() => backlogOpsChildSpawn(target, cu, aws, "postgresql://x"))).toBe("backlog_ops_revisions_since");
});

test("catch-up receipts: all three sections complete, failed 0, its t recorded; it never stands in for a full run or a refresh, nor they for it", () => {
  const ok = (raw: string, mode: BacklogOpsMode, run: string) => codeSync(() => checkBoundReceipt(raw, { mode, sha, run, kind: "backfill" }));
  expect(ok(receipt("backfill-catchup-execute", BACKFILL, catchupOk), "backfill-catchup-execute", BACKFILL)).toBeNull();
  expect(ok(receipt("backfill-catchup-dry", DRY, { ...catchupOk, mode: "dry_run" }), "backfill-catchup-dry", DRY)).toBeNull();
  for (const k of ["fences", "ownership", "revisions"]) {
    expect(ok(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, sections: { ...sections3, [k]: "incomplete" } }), "backfill-catchup-execute", BACKFILL)).toBe("backlog_ops_backfill_incomplete");
    expect(ok(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, [k]: { failed: 1 } }), "backfill-catchup-execute", BACKFILL)).toBe("backlog_ops_backfill_incomplete");
    expect(ok(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, [k]: undefined }), "backfill-catchup-execute", BACKFILL)).toBe("backlog_ops_backfill_incomplete");
  }
  // A refresh-shaped catch-up (revisions not run).
  expect(ok(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, sections: { ...sections3, revisions: "not_run" } }), "backfill-catchup-execute", BACKFILL)).toBe("backlog_ops_backfill_incomplete");
  for (const bad of [undefined, null, 0, -5, 1.5, "1"])
    expect(ok(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, revisions_since_ms: bad }), "backfill-catchup-execute", BACKFILL)).toBe("backlog_ops_backfill_since");
  // A catch-up offered as FULL or as a refresh: its mode differs; a full run's or refresh's offered as a catch-up likewise.
  expect(ok(receipt("backfill-catchup-execute", FULL, catchupOk), "backfill-execute", FULL)).toBe("backlog_ops_bound_backfill_receipt");
  expect(ok(receipt("backfill-catchup-execute", BACKFILL, catchupOk), "backfill-refresh-execute", BACKFILL)).toBe("backlog_ops_bound_backfill_receipt");
  expect(ok(receipt("backfill-execute", BACKFILL, fullOk), "backfill-catchup-execute", BACKFILL)).toBe("backlog_ops_bound_backfill_receipt");
  // Relabelled as a full run: a since-filtered summary never passes as one (nor as a refresh).
  expect(ok(receipt("backfill-execute", FULL, catchupOk), "backfill-execute", FULL)).toBe("backlog_ops_backfill_since");
  expect(ok(receipt("backfill-refresh-execute", BACKFILL, { ...refreshOk, revisions_since_ms: SINCE }), "backfill-refresh-execute", BACKFILL)).toBe("backlog_ops_backfill_since");
});

test("the credential step, catch-up: FULL exactly in scope; its DRY recorded the gate's t; a drain binds a catch-up beside FULL without the fingerprint check", () => {
  const scoped = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }).id;
  const put = (raw: string, scope: string) => JSON.stringify({ ...JSON.parse(raw), scope });
  const base = "/tmp/rt/backlog-ops-bound/";
  const env = { ...dispatchEnv("backfill-catchup-execute"), RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_ORGS: ORG1, BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE) };
  const files: Record<string, string | undefined> = {
    [base + "dry/backlog-ops-receipt.json"]: put(receipt("backfill-catchup-dry", DRY, { ...catchupOk, mode: "dry_run" }), scoped),
    [base + "full/backlog-ops-receipt.json"]: put(receipt("backfill-execute", FULL, fullOk), scoped),
  };
  const read = (p: string) => { const v = files[p]; if (v === undefined) throw new Error("missing"); return v; };
  const d = backlogOpsDispatch(env, true);
  const check = (e: Record<string, string> = env, dd = d) => codeSync(() => checkBoundReceipts(e, dd, read));
  expect(check()).toBeNull();
  const swap = (path: string, raw: string | undefined, e?: Record<string, string>, dd?: ReturnType<typeof backlogOpsDispatch>) => {
    const old = files[path]; files[path] = raw;
    const c = check(e, dd); files[path] = old; return c;
  };
  // The DRY followed another FULL (another t), or none.
  expect(swap(base + "dry/backlog-ops-receipt.json", put(receipt("backfill-catchup-dry", DRY, { ...catchupOk, mode: "dry_run", revisions_since_ms: SINCE - 1 }), scoped))).toBe("backlog_ops_bound_dry_since");
  expect(check({ ...env, BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE + 1) })).toBe("backlog_ops_bound_dry_since");
  expect(check({ ...env, BACKLOG_OPS_REVISIONS_SINCE_MS: "" })).toBe("backlog_ops_revisions_since");
  // FULL: an unscoped run never stands in for a scoped catch-up; a refresh or catch-up never is FULL; FULL incomplete or missing.
  expect(swap(base + "full/backlog-ops-receipt.json", put(receipt("backfill-execute", FULL, fullOk), "all"))).toBe("backlog_ops_bound_backfill_scope");
  expect(swap(base + "full/backlog-ops-receipt.json", put(receipt("backfill-refresh-execute", FULL, refreshOk), scoped))).toBe("backlog_ops_bound_backfill_receipt");
  expect(swap(base + "full/backlog-ops-receipt.json", put(receipt("backfill-execute", FULL, { ...fullOk, sections: { ...sections3, revisions: "incomplete" } }), scoped))).toBe("backlog_ops_backfill_incomplete");
  expect(swap(base + "full/backlog-ops-receipt.json", undefined)).toBe("backlog_ops_bound_full_missing");
  // The catch-up dry binds FULL alone.
  const dryEnv = { ...dispatchEnv("backfill-catchup-dry"), RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_ORGS: ORG1, BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE) };
  expect(check(dryEnv, backlogOpsDispatch(dryEnv, true))).toBeNull();

  // The drain with FULL: its BACKFILL a catch-up (fingerprints differ: no stale refusal) that recorded the same t.
  const denv = { ...drainCatchupEnv(), RUNNER_TEMP: "/tmp/rt" };
  const dfiles: Record<string, string | undefined> = {
    [base + "dry/backlog-ops-receipt.json"]: receipt("drain-dry", DRY, { mode: "dry_run", listed: 1 }),
    [base + "backfill/backlog-ops-receipt.json"]: receipt("backfill-catchup-execute", BACKFILL, catchupOk),
    [base + "full/backlog-ops-receipt.json"]: receipt("backfill-execute", FULL, fullOk),
    [base + "export/backlog-ops-receipt.json"]: receipt("export-execute", EXPORT, exportOk),
  };
  const dread = (p: string) => { const v = dfiles[p]; if (v === undefined) throw new Error("missing"); return v; };
  const dd = backlogOpsDispatch(denv, true);
  const dcheck = (raw?: string, e: Record<string, string> = denv) => {
    const k = base + "backfill/backlog-ops-receipt.json", old = dfiles[k];
    if (raw !== undefined) dfiles[k] = raw;
    const c = codeSync(() => checkBoundReceipts(e, dd, dread)); dfiles[k] = old; return c;
  };
  expect(dcheck()).toBeNull();
  expect(dcheck(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, revisions_since_ms: SINCE + 60_000 }))).toBe("backlog_ops_bound_backfill_since");
  expect(dcheck(undefined, { ...denv, BACKLOG_OPS_REVISIONS_SINCE_MS: "" })).toBe("backlog_ops_revisions_since");
  expect(dcheck(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, revisions: { failed: 2 } }))).toBe("backlog_ops_backfill_incomplete");
  // A refresh there is still fingerprint-checked.
  expect(dcheck(receipt("backfill-refresh-execute", BACKFILL, refreshOk))).toBeNull();
  expect(dcheck(receipt("backfill-refresh-execute", BACKFILL, { ...refreshOk, fingerprint: catchupOk.fingerprint }))).toBe("backlog_ops_backfill_stale");
  // Neither a full run nor any other mode.
  expect(dcheck(receipt("backfill-execute", BACKFILL, fullOk))).toBe("backlog_ops_bound_backfill_receipt");
  expect(dcheck(receipt("backfill-catchup-dry", BACKFILL, { ...catchupOk, mode: "dry_run" }))).toBe("backlog_ops_bound_backfill_receipt");
  // Without FULL a catch-up is not the drain's BACKFILL.
  const plain = { ...dispatchEnv("drain-execute"), RUNNER_TEMP: "/tmp/rt" };
  expect(codeSync(() => checkBoundReceipts(plain, backlogOpsDispatch(plain, true), dread))).toBe("backlog_ops_bound_backfill_receipt");
});

const catchupGate = async (mode: BacklogOpsMode, mutate: (f: Fixture) => void = () => {}, extra: Record<string, string> = {}) => {
  const f = githubFixture(mode);
  mutate(f);
  try {
    return await backlogOpsGithubGate({ ...context, ...dispatchEnv(mode), ...extra }, githubGet(f), true, { enabled: true });
  } catch (e) { return (e as { code?: string }).code ?? String(e); }
};

test("gate, catch-up: FULL a backfill-execute under 24 h before the DRY; t = FULL's created_at minus the margin, from the API only", async () => {
  for (const mode of ["backfill-catchup-dry", "backfill-catchup-execute"] as const) {
    let fullAt = 0;
    const r = await catchupGate(mode, (f) => { fullAt = Date.parse(f.bound[FULL].created_at); });
    expect(typeof r).toBe("object");
    expect((r as { revisionsSinceMs: number }).revisionsSinceMs).toBe(fullAt - BACKLOG_OPS_CATCHUP_MARGIN_MS);
    // A dispatch input cannot set t.
    const r2 = await catchupGate(mode, () => {}, { BACKLOG_OPS_REVISIONS_SINCE_MS: "5" });
    expect((r2 as { revisionsSinceMs: number }).revisionsSinceMs).not.toBe(5);
    const cases: Array<[(f: Fixture) => void, string]> = [
      [(f) => { f.bound[FULL].created_at = hoursAgo(24.1); }, "backlog_ops_gate_full_run"],
      [(f) => { f.bound[FULL].display_title = backlogOpsRunName("backfill-refresh-execute", sha); }, "backlog_ops_gate_full_run"],
      [(f) => { f.bound[FULL].display_title = backlogOpsRunName("backfill-catchup-execute", sha); }, "backlog_ops_gate_full_run"],
      [(f) => { f.bound[FULL].display_title = backlogOpsRunName("backfill-dry", sha); }, "backlog_ops_gate_full_run"],
      [(f) => { f.bound[FULL].status = "in_progress"; }, "backlog_ops_gate_full_run"],
      [(f) => { f.bound[FULL].head_sha = "b".repeat(40); }, "backlog_ops_gate_full_run"],
      [(f) => { f.artifacts[FULL] = 0; }, "backlog_ops_gate_full_artifact"],
      [(f) => { f.run.display_title = backlogOpsRunName("backfill-execute", sha); }, "backlog_ops_gate_run"],
    ];
    for (const [m, want] of cases) expect(await catchupGate(mode, m)).toBe(want);
  }
  // The execute's DRY is a catch-up dry, created after FULL.
  expect(await catchupGate("backfill-catchup-execute", (f) => { f.bound[DRY].display_title = backlogOpsRunName("backfill-dry", sha); })).toBe("backlog_ops_gate_dry_run");
  expect(await catchupGate("backfill-catchup-execute", (f) => { f.bound[DRY].display_title = backlogOpsRunName("backfill-refresh-dry", sha); })).toBe("backlog_ops_gate_dry_run");
  expect(await catchupGate("backfill-catchup-execute", (f) => { f.bound[FULL].created_at = hoursAgo(2); })).toBe("backlog_ops_gate_full_order");
  // Within 24 h of FULL is the only age rule (no 3 h freshness on a catch-up's own bindings).
  expect(typeof await catchupGate("backfill-catchup-execute", (f) => { f.bound[FULL].created_at = hoursAgo(20); })).toBe("object");
  expect(BACKLOG_OPS_CATCHUP_MARGIN_MS).toBe(15 * 60_000);
  expect(BACKLOG_OPS_BINDING_MAX_AGE_MS).toBe(24 * 3600_000);
  // Every other mode without FULL: no t.
  for (const mode of BACKLOG_OPS_MODES.filter((m) => !m.startsWith("backfill-catchup-") && !m.startsWith("marker-")))
    expect((await catchupGate(mode) as { revisionsSinceMs: unknown }).revisionsSinceMs).toBeNull();
});

test("gate, drain-execute with FULL: a fresh catch-up as BACKFILL, as a refresh; never without FULL nor as export-execute's BACKFILL", async () => {
  const asCatchup = (f: Fixture) => { f.bound[BACKFILL] = f.mk(BACKFILL, "backfill-catchup-execute", 2 * 3600_000); };
  let fullAt = 0;
  const r = await catchupGate("drain-execute", (f) => { asCatchup(f); fullAt = Date.parse(f.bound[FULL].created_at); }, drainFullEnv());
  expect((r as { revisionsSinceMs: number }).revisionsSinceMs).toBe(fullAt - BACKLOG_OPS_CATCHUP_MARGIN_MS);
  const g = (m: (f: Fixture) => void) => gate("drain-execute", (f) => { asCatchup(f); m(f); }, drainFullEnv());
  expect(await g((f) => { f.bound[BACKFILL].created_at = hoursAgo(3.1); })).toBe("backlog_ops_gate_backfill_run");
  expect(await g((f) => { f.bound[FULL].created_at = hoursAgo(1.5); })).toBe("backlog_ops_gate_full_order");
  expect(await g((f) => { f.bound[EXPORT].created_at = hoursAgo(2.5); })).toBe("backlog_ops_gate_order");
  expect(await g((f) => { f.bound[BACKFILL].display_title = backlogOpsRunName("backfill-catchup-dry", sha); })).toBe("backlog_ops_gate_backfill_run");
  expect(await gate("drain-execute", asCatchup)).toBe("backlog_ops_gate_backfill_run");
  expect(await gate("export-execute", asCatchup)).toBe("backlog_ops_gate_backfill_run");
});

test("relocated ledger: every S3 tool child gets INGEST_LEDGER_HOME_GUARD=on; the backfill and the drain get the ledger bucket when set", () => {
  const aws = { accessKeyId: "ASIAEXAMPLEEXAMPLE", secretAccessKey: "s", sessionToken: "t" };
  const base = { ...target, PATH: "/usr/bin", HOME: "/h" };
  const ledger = { BACKLOG_OPS_LEDGER_BUCKET: "example-ledger-bucket", BACKLOG_OPS_LEDGER_REGION: "us-west-2" };
  const db = (mode: BacklogOpsMode) => (mode.startsWith("drain-") ? null : "postgresql://x");
  const session = (mode: BacklogOpsMode) => (mode === "presence-dry" ? "session-0001" : null);
  for (const mode of ["backfill-dry", "backfill-refresh-dry", "drain-dry", "export-dry", "presence-dry"] as BacklogOpsMode[]) {
    const d = backlogOpsDispatch(dispatchEnv(mode));
    if (mode === "presence-dry") {
      // Reads no S3: no ledger variable at all, even with the ledger target set.
      for (const parent of [base, { ...base, ...ledger }]) expect(Object.keys(backlogOpsChildSpawn(parent, d, aws, db(mode), session(mode)).env).filter((k) => k.startsWith("INGEST_"))).toEqual([]);
      continue;
    }
    // The guard is forced even when the parent sets it off or omits it: never inherited.
    for (const parent of [base, { ...base, INGEST_LEDGER_HOME_GUARD: "off" }]) {
      const plain = backlogOpsChildSpawn(parent, d, aws, db(mode), session(mode)).env;
      expect(plain.INGEST_LEDGER_HOME_GUARD).toBe("on");
      expect(plain).not.toHaveProperty("INGEST_LEDGER_BUCKET");
      expect(plain).not.toHaveProperty("INGEST_LEDGER_REGION");
    }
    const routed = backlogOpsChildSpawn({ ...base, ...ledger }, d, aws, db(mode), session(mode)).env;
    expect(routed.INGEST_LEDGER_HOME_GUARD).toBe("on");
    if (mode.startsWith("backfill-") || mode.startsWith("drain-")) {
      expect(routed.INGEST_LEDGER_BUCKET).toBe("example-ledger-bucket");
      expect(routed.INGEST_LEDGER_REGION).toBe("us-west-2");
    } else expect(routed).not.toHaveProperty("INGEST_LEDGER_BUCKET");
    expect(routed).not.toHaveProperty("INGEST_LEDGER_ENDPOINT");
    expect(routed).not.toHaveProperty("BACKLOG_OPS_LEDGER_BUCKET");
  }
  expect(backlogOpsLedgerEnv({ mode: "drain-execute" }, null)).toEqual({ INGEST_LEDGER_HOME_GUARD: "on" });
});

test("relocated ledger target: both or neither, shape-checked, never the Locker bucket", () => {
  const t = backlogOpsTarget(target);
  expect(backlogOpsLedgerTarget({}, t)).toBeNull();
  expect(backlogOpsLedgerTarget({ BACKLOG_OPS_LEDGER_BUCKET: "", BACKLOG_OPS_LEDGER_REGION: "" }, t)).toBeNull();
  expect(backlogOpsLedgerTarget({ BACKLOG_OPS_LEDGER_BUCKET: "example-ledger-bucket", BACKLOG_OPS_LEDGER_REGION: "us-west-2" }, t)).toEqual({ bucket: "example-ledger-bucket", region: "us-west-2" });
  expect(codeSync(() => backlogOpsLedgerTarget({ BACKLOG_OPS_LEDGER_BUCKET: "example-ledger-bucket" }, t))).toBe("backlog_ops_target_ledger_region");
  expect(codeSync(() => backlogOpsLedgerTarget({ BACKLOG_OPS_LEDGER_BUCKET: "example-ledger-bucket", BACKLOG_OPS_LEDGER_REGION: "west" }, t))).toBe("backlog_ops_target_ledger_region");
  expect(codeSync(() => backlogOpsLedgerTarget({ BACKLOG_OPS_LEDGER_REGION: "us-west-2" }, t))).toBe("backlog_ops_target_ledger_bucket");
  expect(codeSync(() => backlogOpsLedgerTarget({ BACKLOG_OPS_LEDGER_BUCKET: "Bad_Bucket", BACKLOG_OPS_LEDGER_REGION: "us-west-2" }, t))).toBe("backlog_ops_target_ledger_bucket");
  expect(codeSync(() => backlogOpsLedgerTarget({ BACKLOG_OPS_LEDGER_BUCKET: t.bucket, BACKLOG_OPS_LEDGER_REGION: "us-west-2" }, t))).toBe("backlog_ops_target_ledger_bucket");
});

test("workflow: the tool step passes the ledger bucket from protected variables; the guard comes from code, not the step", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../" + BACKLOG_OPS_WORKFLOW, import.meta.url)), "utf8");
  const step = yml.slice(yml.indexOf("      - name: Run the backlog tool"), yml.indexOf("run: bun scripts/backlog-ops.ts"));
  // A step-level value would be decorative: the child's environment is rebuilt from an allowlist (backlogOpsChildSpawn).
  expect(step).not.toMatch(/^\s+INGEST_LEDGER_HOME_GUARD:/mu);
  expect(step).toContain("          BACKLOG_OPS_LEDGER_BUCKET: ${{ vars.BACKLOG_OPS_LEDGER_BUCKET }}\n");
  expect(step).toContain("          BACKLOG_OPS_LEDGER_REGION: ${{ vars.BACKLOG_OPS_LEDGER_REGION }}\n");
  // Never a literal value, an input, or an endpoint; never a guard switched off anywhere.
  expect(yml).not.toMatch(/INGEST_LEDGER_HOME_GUARD: (?!"on")/u);
  expect(yml).not.toContain("INGEST_LEDGER_ENDPOINT");
  expect(yml).not.toMatch(/INGEST_LEDGER_BUCKET:/u);
});

test("receipts record the ledger target as a hash (never the name); a ledger tool's execute binds the same target", () => {
  const L = { bucket: "example-ledger-bucket", region: "us-west-2" };
  const ledgerVars = { BACKLOG_OPS_LEDGER_BUCKET: L.bucket, BACKLOG_OPS_LEDGER_REGION: L.region };
  for (const mode of ["backfill-dry", "backfill-execute", "drain-dry", "drain-execute", "backfill-refresh-execute", "backfill-catchup-dry"] as BacklogOpsMode[]) {
    const id = backlogOpsLedgerId({ mode }, L);
    expect(id).toMatch(/^ledger_[0-9a-f]{32}$/u);
    expect(backlogOpsLedgerId({ mode }, null)).toBe("none");
  }
  for (const mode of ["export-dry", "export-execute", "presence-dry"] as BacklogOpsMode[]) expect(backlogOpsLedgerId({ mode }, L)).toBe("none");
  const id = backlogOpsLedgerId({ mode: "drain-dry" }, L);
  expect(backlogOpsLedgerId({ mode: "drain-dry" }, { ...L, bucket: "example-other-ledger" })).not.toBe(id);
  expect(backlogOpsLedgerId({ mode: "drain-dry" }, { ...L, region: "us-east-2" })).not.toBe(id);
  expect(backlogOpsLedgerId({ mode: "backfill-dry" }, L)).toBe(id); // one id per target, whichever tool
  const d = backlogOpsDispatch(dispatchEnv("drain-dry"));
  const r = backlogOpsReceipt(d, "9", 0, JSON.stringify({ mode: "dry_run", listed: 1 }), "all", id);
  expect(r.ledger).toBe(id);
  expect(JSON.stringify(r)).not.toContain(L.bucket);
  expect(backlogOpsReceipt(d, "9", 0, "{}").ledger).toBe("none");
  expect(codeSync(() => backlogOpsReceipt(d, "9", 0, "{}", "all", L.bucket))).toBe("backlog_ops_ledger_id");

  // The drain execute: its dry run, BACKFILL and (a ledger tool) must carry the same target; the export (no ledger) need not.
  const env = { ...dispatchEnv("drain-execute"), ...target, ...ledgerVars, RUNNER_TEMP: "/tmp/rt" };
  const withLedger = (raw: string, ledger?: string) => JSON.stringify({ ...JSON.parse(raw), ...(ledger !== undefined ? { ledger } : {}) });
  const files = (dry?: string, backfill?: string, exp?: string): Record<string, string> => ({
    "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": withLedger(receipt("drain-dry", DRY, { mode: "dry_run", listed: 1 }), dry),
    "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json": withLedger(receipt("backfill-execute", BACKFILL, backfillOk), backfill),
    "/tmp/rt/backlog-ops-bound/export/backlog-ops-receipt.json": withLedger(receipt("export-execute", EXPORT, exportOk), exp),
  });
  const check = (e: Record<string, string>, f: Record<string, string>) => codeSync(() => checkBoundReceipts(e, backlogOpsDispatch(e, true), (p: string) => f[p]!));
  const other = backlogOpsLedgerId({ mode: "drain-dry" }, { ...L, bucket: "example-other-ledger" });
  expect(check(env, files(id, id, "none"))).toBeNull();
  expect(check(env, files(other, id, "none"))).toBe("backlog_ops_bound_drain_ledger");
  expect(check(env, files("none", id, "none"))).toBe("backlog_ops_bound_drain_ledger");
  expect(check(env, files(undefined, id, "none"))).toBe("backlog_ops_bound_drain_ledger"); // an older receipt: none
  expect(check(env, files(id, other, "none"))).toBe("backlog_ops_bound_backfill_ledger");
  expect(check(env, files(id, id, other))).toBeNull(); // the export takes no ledger bucket: not compared
  expect(check(env, files(id, id, "ledger_bad"))).toBeNull();
  // The variables unset now: a dry run that had them refuses; older receipts (no field) bind as before.
  const plain = { ...dispatchEnv("drain-execute"), ...target, RUNNER_TEMP: "/tmp/rt" };
  expect(check(plain, files(undefined, undefined, undefined))).toBeNull();
  expect(check(plain, files("none", "none", undefined))).toBeNull();
  expect(check(plain, files(id, undefined, undefined))).toBe("backlog_ops_bound_drain_ledger");
  // A backfill execute binds its own dry run the same way.
  const bf = { ...dispatchEnv("backfill-execute"), ...target, ...ledgerVars, RUNNER_TEMP: "/tmp/rt" };
  const bfFiles = (dry?: string) => ({ "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": withLedger(receipt("backfill-dry", DRY, { ...backfillOk, mode: "dry_run" }), dry) });
  expect(check(bf, bfFiles(id))).toBeNull();
  expect(check(bf, bfFiles(other))).toBe("backlog_ops_bound_backfill_ledger");
  // An export execute ignores the ledger field of what it binds.
  const ex = { ...dispatchEnv("export-execute"), ...target, ...ledgerVars, RUNNER_TEMP: "/tmp/rt" };
  expect(check(ex, {
    "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": withLedger(receipt("export-dry", DRY, { ...exportOk, mode: "dry_run" }), "none"),
    "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json": withLedger(receipt("backfill-execute", BACKFILL, backfillOk), other),
  })).toBeNull();
});

test("workflow: the proof runs on a change to the ledger-aware tools, and runs their store and guard tests", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../" + BACKLOG_OPS_WORKFLOW, import.meta.url)), "utf8");
  for (const parent of ["  pull_request:\n", "  push:\n"]) {
    const block = yml.slice(yml.indexOf(parent), yml.indexOf("\n\n", yml.indexOf(parent)));
    const paths = block.slice(block.indexOf("    paths:\n")) + "\n";
    for (const f of ["scripts/upload-fence-backfill.ts", "scripts/buffered-drain.ts", "src/session-ingest/ledger-tool-store.ts", "src/session-ingest/__tests__/ledger-tool-store*",
      "src/session-ingest/ledger-store.ts", "src/session-ingest/buffered-drain.ts", "src/session-ingest/upload-fence-backfill.ts",
      "src/session-ingest/__tests__/buffered-drain.test.ts", "src/session-ingest/__tests__/upload-fence-backfill.pglite.test.ts"])
      expect(paths).toContain(`      - ${f}\n`);
  }
  const proof = yml.slice(yml.indexOf("  proof:\n"), yml.indexOf("  prerequisite-gate:"));
  expect(proof).toMatch(/^ {8}run: bun test --timeout \d+ \.\/src\/session-ingest\/__tests__\/ledger-tool-store\.test\.ts$/mu);
  for (const f of ["buffered-drain.test.ts", "upload-fence-backfill.pglite.test.ts"])
    expect(proof).toContain(`          bun test --timeout 300000 ./src/session-ingest/__tests__/${f}\n`);
});

// ---- Path B (no-head parity) ----

test("Path B: env only (a secret list inside the scope, a bounded age variable), export and drain modes only; an id, never an org", () => {
  const scope = backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG1},${ORG2}` });
  const nhp = (e: Record<string, string>, mode: BacklogOpsMode = "export-dry", sc = scope) => backlogOpsNoHeadParity(e, { mode }, sc);
  expect(nhp({})).toBeNull();
  expect(nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: " ", BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "" })).toBeNull();
  const one = nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ORG1, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" })!;
  expect(one.orgs).toEqual([ORG1]);
  expect(one.maxAgeSeconds).toBe(3600);
  expect(one.id).toMatch(/^nhp_[0-9a-f]{32}$/u);
  expect(one.id).not.toContain(ORG1.slice(0, 8));
  // The id binds both the list and the age.
  expect(nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ORG1, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3601" })!.id).not.toBe(one.id);
  expect(nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: `${ORG2},${ORG1}`, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" })!.id).not.toBe(one.id);
  expect(nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: `${ORG2},${ORG1}`, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" })!.id)
    .toBe(nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: `${ORG1},${ORG2}`, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" })!.id);
  expect(nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ORG1, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" }, "drain-execute")!.id).toBe(one.id);
  // (d) a subset of the run's scope: a scoped run, every org in it.
  expect(codeSync(() => nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ORG1, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" }, "export-dry", backlogOpsScope({}))))
    .toBe("backlog_ops_no_head_parity_scope");
  expect(codeSync(() => nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ORG2, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" }, "export-dry", backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }))))
    .toBe("backlog_ops_no_head_parity_scope");
  for (const bad of [ORG2.toUpperCase(), `${ORG1},`, `${ORG1},${ORG1}`, "org-a", `${ORG1}, ${ORG2}`])
    expect(codeSync(() => nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: bad, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" }))).toBe("backlog_ops_no_head_parity_orgs");
  // The age: required with the list, refused without it, digits 60..21600.
  for (const age of ["", "59", "21601", "3600s", "PT1H", "0", "-1", "03600"])
    expect(codeSync(() => nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ORG1, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: age }))).toBe("backlog_ops_no_head_parity_max_age");
  expect(codeSync(() => nhp({ BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" }))).toBe("backlog_ops_no_head_parity_max_age");
  // Every other tool refuses either variable.
  for (const mode of BACKLOG_OPS_MODES.filter((m) => !m.startsWith("export-") && !m.startsWith("drain-"))) {
    expect(codeSync(() => nhp({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ORG1 }, mode))).toBe("backlog_ops_no_head_parity_unexpected");
    expect(codeSync(() => nhp({ BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" }, mode))).toBe("backlog_ops_no_head_parity_unexpected");
    expect(nhp({}, mode)).toBeNull();
  }
});

test("Path B: the export gets the age in argv and the list on stdin only; unset, every argv, stdin and receipt is byte-identical", () => {
  const aws = { accessKeyId: "ASIA0000000000000000", secretAccessKey: "s", sessionToken: "t" };
  const scoped = { ...target, BACKLOG_OPS_ORGS: `${ORG1},${ORG2}` };
  const on = { ...scoped, BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ORG1, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: "3600" };
  for (const mode of ["export-dry", "export-execute"] as BacklogOpsMode[]) {
    const d = backlogOpsDispatch(dispatchEnv(mode), true);
    const off = backlogOpsChildSpawn(scoped, d, aws, "postgresql://x");
    expect(off.input).toBe(JSON.stringify({ dbUrl: "postgresql://x" }) + "\n");
    expect(off.args.slice(1)).toEqual(backlogOpsToolArgs(d, backlogOpsTarget(target), backlogOpsScope(scoped)).args);
    expect(off.args.join(" ")).not.toContain("no-head-parity");
    const spawned = backlogOpsChildSpawn(on, d, aws, "postgresql://x");
    expect(spawned.args.slice(-2)).toEqual(["--no-head-parity-max-age", "3600"]);
    expect(spawned.args.slice(1, -2)).toEqual(off.args.slice(1));
    expect(spawned.args.filter((a) => a === ORG1).length).toBe(1); // only the scope's own --org
    expect(JSON.parse(spawned.input!)).toEqual({ dbUrl: "postgresql://x", noHeadParityOrgs: [ORG1] });
    expect(Object.values(spawned.env).join(" ")).not.toContain(ORG1);
  }
  // The drain tool gets nothing of Path B (its binding is refusal-only, in checkBoundReceipts).
  for (const mode of ["drain-dry", "drain-execute"] as BacklogOpsMode[]) {
    const d = backlogOpsDispatch(dispatchEnv(mode), true);
    const off = backlogOpsChildSpawn(scoped, d, aws, null), withNhp = backlogOpsChildSpawn(on, d, aws, null);
    expect(withNhp).toEqual(off);
    expect(codeSync(() => backlogOpsToolArgs(d, backlogOpsTarget(target), backlogOpsScope(scoped), null, backlogOpsNoHeadParity(on, d, backlogOpsScope(scoped))))).toBe("backlog_ops_no_head_parity_unexpected");
  }
  // Receipts: no field when unset (the same bytes as before Path B); the id when set; never an org.
  const d = backlogOpsDispatch(dispatchEnv("export-dry"));
  const before = backlogOpsReceipt(d, "9", 0, JSON.stringify({ mode: "dry_run", failed: 0 }), "all", "none");
  expect(JSON.stringify(before)).toBe(JSON.stringify({ contract: BACKLOG_OPS_RECEIPT_CONTRACT, mode: "export-dry", sha, run: "9", scope: "all", ledger: "none", exitCode: 0, summary: { mode: "dry_run", failed: 0 } }));
  expect(JSON.stringify(backlogOpsReceipt(d, "9", 0, JSON.stringify({ mode: "dry_run", failed: 0 }), "all", "none", "none"))).toBe(JSON.stringify(before));
  const id = backlogOpsNoHeadParity(on, d, backlogOpsScope(on))!.id;
  const withId = backlogOpsReceipt(d, "9", 0, JSON.stringify({ mode: "dry_run", failed: 0 }), "all", "none", id);
  expect(withId.no_head_parity).toBe(id);
  expect(JSON.stringify(withId)).not.toContain(ORG1);
  expect(codeSync(() => backlogOpsReceipt(d, "9", 0, "{}", "all", "none", ORG1))).toBe("backlog_ops_no_head_parity_id");
});

test("Path B bindings: an export-execute's DRY and a drain-execute's EXPORT must carry this run's id; unset binds as before", () => {
  const scoped = backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG1},${ORG2}` }).id;
  const base = { BACKLOG_OPS_ORGS: `${ORG1},${ORG2}`, RUNNER_TEMP: "/tmp/rt" };
  const nhpEnv = (orgs: string, age: string) => ({ BACKLOG_OPS_NO_HEAD_PARITY_ORGS: orgs, BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: age });
  const idOf = (orgs: string, age: string) => backlogOpsNoHeadParity({ ...base, ...nhpEnv(orgs, age) }, { mode: "export-dry" }, backlogOpsScope(base))!.id;
  const A1 = idOf(ORG1, "3600"), OTHER_LIST = idOf(`${ORG1},${ORG2}`, "3600"), OTHER_AGE = idOf(ORG1, "7200");
  const put = (raw: string, nhp?: string) => JSON.stringify({ ...JSON.parse(raw), scope: scoped, ...(nhp !== undefined ? { no_head_parity: nhp } : {}) });
  // (b) export-execute binds its DRY.
  const exFiles = (dry?: string): Record<string, string> => ({
    "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": put(receipt("export-dry", DRY, { ...exportOk, mode: "dry_run" }), dry),
    "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json": put(receipt("backfill-execute", BACKFILL, backfillOk)),
  });
  const ex = (e: Record<string, string>, f: Record<string, string>) => {
    const env = { ...dispatchEnv("export-execute"), ...e };
    return codeSync(() => checkBoundReceipts(env, backlogOpsDispatch(env, true), (p: string) => f[p]!));
  };
  expect(ex(base, exFiles())).toBeNull(); // unset, and a receipt from before Path B
  expect(ex({ ...base, ...nhpEnv(ORG1, "3600") }, exFiles(A1))).toBeNull();
  expect(ex({ ...base, ...nhpEnv(ORG1, "3600") }, exFiles(OTHER_LIST))).toBe("backlog_ops_bound_dry_no_head_parity");
  expect(ex({ ...base, ...nhpEnv(ORG1, "3600") }, exFiles(OTHER_AGE))).toBe("backlog_ops_bound_dry_no_head_parity");
  expect(ex({ ...base, ...nhpEnv(ORG1, "3600") }, exFiles())).toBe("backlog_ops_bound_dry_no_head_parity"); // dry ran without it
  expect(ex(base, exFiles(A1))).toBe("backlog_ops_bound_dry_no_head_parity"); // dry ran with it, execute without
  expect(ex({ ...base, ...nhpEnv(ORG1, "3600") }, exFiles("nhp_bad"))).toBe("backlog_ops_bound_dry_no_head_parity");
  // A list outside the scope refuses before any receipt is compared.
  expect(ex({ ...base, BACKLOG_OPS_ORGS: ORG2, ...nhpEnv(ORG1, "3600") }, exFiles(A1))).toBe("backlog_ops_no_head_parity_scope");
  // (e) drain-execute binds its EXPORT's id (refusal only); its DRY and BACKFILL are not compared.
  const drFiles = (exp?: string, dry?: string): Record<string, string> => ({
    "/tmp/rt/backlog-ops-bound/dry/backlog-ops-receipt.json": put(receipt("drain-dry", DRY, { mode: "dry_run", listed: 1 }), dry),
    "/tmp/rt/backlog-ops-bound/backfill/backlog-ops-receipt.json": put(receipt("backfill-execute", BACKFILL, backfillOk)),
    "/tmp/rt/backlog-ops-bound/export/backlog-ops-receipt.json": put(receipt("export-execute", EXPORT, exportOk), exp),
  });
  const dr = (e: Record<string, string>, f: Record<string, string>) => {
    const env = { ...dispatchEnv("drain-execute"), ...e };
    return codeSync(() => checkBoundReceipts(env, backlogOpsDispatch(env, true), (p: string) => f[p]!));
  };
  expect(dr(base, drFiles())).toBeNull();
  expect(dr({ ...base, ...nhpEnv(ORG1, "3600") }, drFiles(A1))).toBeNull();
  expect(dr({ ...base, ...nhpEnv(ORG1, "3600") }, drFiles(A1, "none"))).toBeNull();
  expect(dr({ ...base, ...nhpEnv(ORG1, "3600") }, drFiles(OTHER_AGE))).toBe("backlog_ops_bound_export_no_head_parity");
  expect(dr({ ...base, ...nhpEnv(ORG1, "3600") }, drFiles())).toBe("backlog_ops_bound_export_no_head_parity");
  expect(dr(base, drFiles(A1))).toBe("backlog_ops_bound_export_no_head_parity");
});

test("workflow: Path B comes from a secret and a variable for export and drain modes only, never a dispatch input", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../" + BACKLOG_OPS_WORKFLOW, import.meta.url)), "utf8");
  expect(yml).toContain("BACKLOG_OPS_NO_HEAD_PARITY_ORGS: ${{ (startsWith(inputs.mode, 'export-') || startsWith(inputs.mode, 'drain-')) && secrets.BACKLOG_OPS_NO_HEAD_PARITY_ORGS || '' }}");
  expect(yml).toContain("BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS: ${{ (startsWith(inputs.mode, 'export-') || startsWith(inputs.mode, 'drain-')) && vars.BACKLOG_OPS_NO_HEAD_PARITY_MAX_AGE_SECONDS || '' }}");
  expect(yml).not.toContain("vars.BACKLOG_OPS_NO_HEAD_PARITY_ORGS");
  expect(yml).not.toMatch(/inputs\.[a-z_]*(parity|head)/u);
  const inputs = yml.slice(yml.indexOf("    inputs:"), yml.indexOf("  pull_request:"));
  expect(inputs.match(/^      [a-z_]+:$/gmu)?.length).toBe(15); // 10 + rematerialize (T97 gap a) + verify_after + stop_deploy_run + quiet_seconds + quiet_run
});

// ---- marker: marker-dry / marker-execute (the no-hold fence-authority marker, after the catch-up, before the drain) ----

const ATTEST = "worker_http_admission_off,control_mirror_on";
const markerDryOk = { sql: "unchanged", org_results: { org_0: { verdict: "ready" } }, mode: "dry_run", orgs: 1, orgs_ready: 1, orgs_present: 0, orgs_written: 0, orgs_refused: 0, stop: "absent" };

test("marker dispatch: the dry binds its catch-up and FULL; the execute adds its DRY and the exact ATTEST clause naming the scope id", () => {
  const ok = (e: Record<string, string>) => codeSync(() => backlogOpsDispatch(e, true));
  const scopeId = MARKER_SCOPE();
  const x = backlogOpsDispatch(dispatchEnv("marker-execute"), true);
  expect(x.confirmation).toBe(`MARKER-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} FULL ${FULL} STOP ${STOP} QUIET ${QUIET} ATTEST ${scopeId} ${ATTEST}`);
  expect([x.stopDeployRun, x.quietRun]).toEqual([STOP, QUIET]);
  expect(x.attestScope).toBe(scopeId);
  expect([x.dryRun, x.backfillRun, x.fullBackfillRun, x.exportRun]).toEqual([DRY, BACKFILL, FULL, null]);
  const dry = backlogOpsDispatch(dispatchEnv("marker-dry"), true);
  expect([dry.dryRun, dry.backfillRun, dry.fullBackfillRun, dry.confirmation, dry.attestScope]).toEqual([null, BACKFILL, FULL, "", null]);
  // Any well-formed scope id parses here (the gate has no scope secret); the credential step compares it with the run's.
  const other = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG2 }).id;
  const pre = `MARKER-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} FULL ${FULL} STOP ${STOP} QUIET ${QUIET}`;
  expect(backlogOpsDispatch(dispatchEnv("marker-execute", { BACKLOG_OPS_CONFIRMATION: `${pre} ATTEST ${other} ${ATTEST}` }), true).attestScope).toBe(other);
  // The clause: the scope id, then exactly the tokens, in order; without, reordered, partial, cased, extended or unscoped it refuses.
  for (const c of [pre, `${pre} ATTEST ${ATTEST}`, `${pre} ATTEST all ${ATTEST}`, `${pre} ATTEST ${scopeId}`, `${pre} ATTEST ${scopeId} control_mirror_on,worker_http_admission_off`,
    `${pre} ATTEST ${scopeId} worker_http_admission_off`, `${pre} ATTEST ${scopeId} ${ATTEST.toUpperCase()}`, `${pre} ATTEST ${scopeId} ${ATTEST},rearm_sweeper_live`,
    `${pre} attest ${scopeId} ${ATTEST}`, `${pre} ATTEST ${scopeId.toUpperCase()} ${ATTEST}`, `${pre} ATTEST ${scopeId}0 ${ATTEST}`, `${pre} ATTEST ${ATTEST} ${scopeId}`,
    `MARKER-EXECUTE ${sha} DRY ${DRY} FULL ${FULL} BACKFILL ${BACKFILL} STOP ${STOP} QUIET ${QUIET} ATTEST ${scopeId} ${ATTEST}`, `${pre}  ATTEST ${scopeId} ${ATTEST}`, `${pre} ATTEST ${scopeId}  ${ATTEST}`])
    expect(ok(dispatchEnv("marker-execute", { BACKLOG_OPS_CONFIRMATION: c }))).toBe("backlog_ops_confirmation");
  // Bindings each refuse missing, misplaced or duplicated.
  expect(ok(dispatchEnv("marker-execute", { BACKLOG_OPS_DRY_RUN: "" }))).toBe("backlog_ops_dry_run");
  expect(ok(dispatchEnv("marker-dry", { BACKLOG_OPS_DRY_RUN: DRY }))).toBe("backlog_ops_dry_run");
  for (const mode of ["marker-dry", "marker-execute"] as const) {
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_BACKFILL_RUN: "" }))).toBe("backlog_ops_backfill_run");
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_FULL_BACKFILL_RUN: "" }))).toBe("backlog_ops_full_backfill_run");
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_EXPORT_RUN: EXPORT }))).toBe("backlog_ops_export_run");
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_MAX_OBJECTS: "10" }))).toBe("backlog_ops_max_objects");
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_SLOTS_READ: "org" }))).toBe("backlog_ops_slots_read");
  }
  expect(ok(dispatchEnv("marker-dry", { BACKLOG_OPS_FULL_BACKFILL_RUN: BACKFILL }))).toBe("backlog_ops_bindings");
  expect(ok(dispatchEnv("marker-dry", { BACKLOG_OPS_CONFIRMATION: `MARKER-DRY ${sha}` }))).toBe("backlog_ops_confirmation");
  expect(codeSync(() => backlogOpsDispatch(dispatchEnv("marker-execute"), false))).toBe("backlog_ops_dormant");
  expect(backlogOpsEnvironment("marker-execute")).toBe(BACKLOG_OPS_EXECUTE_ENVIRONMENT);
  expect(backlogOpsEnvironment("marker-dry")).toBe(BACKLOG_OPS_DRY_ENVIRONMENT);
  // BACKFILL is a catch-up only (no refresh alternative); FULL a full run.
  const b = (e: Record<string, string>) => backlogOpsBindings(backlogOpsDispatch(e, true)).map((y) => [y.kind, y.mode, y.run, y.altMode ?? null]);
  expect(b(dispatchEnv("marker-dry"))).toEqual([["backfill", "backfill-catchup-execute", BACKFILL, null], ["full", "backfill-execute", FULL, null]]);
  expect(b(dispatchEnv("marker-execute"))).toEqual([["dry", "marker-dry", DRY, null], ["backfill", "backfill-catchup-execute", BACKFILL, null],
    ["full", "backfill-execute", FULL, null]]);
  // A hand-built dispatch without FULL or BACKFILL is refused by the bindings too.
  expect(codeSync(() => backlogOpsBindings({ ...x, fullBackfillRun: null }))).toBe("backlog_ops_full_backfill_run");
  expect(codeSync(() => backlogOpsBindings({ ...x, backfillRun: null }))).toBe("backlog_ops_full_backfill_run");
});

test("marker argv: sorted orgs, the read-only database, the key and ATTEST tokens on the execute only, the catch-up's created_at, a ledger tool, never t", () => {
  const t = backlogOpsTarget(target), scope = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 });
  const dry = backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv("marker-dry"), true), t, scope, null, null, CREATED);
  expect(dry).toEqual({ script: "scripts/fence-authority-marker.ts", needsDb: true,
    args: ["--dry-run", "--bucket", target.BACKLOG_OPS_BUCKET, "--region", "us-east-1", "--catchup-created-ms", String(CREATED), "--org", ORG1] });
  const xd = backlogOpsDispatch(dispatchEnv("marker-execute"), true);
  const exe = backlogOpsToolArgs(xd, t, scope, null, null, CREATED);
  expect(exe.args).toEqual(["--execute", "--bucket", target.BACKLOG_OPS_BUCKET, "--region", "us-east-1", "--kms-key-arn", target.BACKLOG_OPS_KMS_KEY_ARN,
    "--attest", ATTEST, "--attest-scope", MARKER_SCOPE(), "--catchup-created-ms", String(CREATED), "--org", ORG1]);
  expect(backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv("marker-dry"), true), t, backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG2},${ORG1}` }), null, null, CREATED).args.slice(-4))
    .toEqual(["--org", ORG1, "--org", ORG2]);
  expect(exe.needsDb).toBe(true);
  expect(backlogOpsRole(xd, t)).toBe(t.executeRoleArn);
  expect(codeSync(() => backlogOpsToolArgs(xd, t, backlogOpsScope({}), null, null, CREATED))).toBe("backlog_ops_marker_scope");
  expect(codeSync(() => backlogOpsToolArgs(xd, t, scope, SINCE, null, CREATED))).toBe("backlog_ops_revisions_since");
  for (const bad of [null, 0, -1, 1.5]) expect(codeSync(() => backlogOpsToolArgs(xd, t, scope, null, null, bad as number | null))).toBe("backlog_ops_catchup_created");
  // Every other tool refuses a catch-up created_at.
  expect(codeSync(() => backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv("drain-dry"), true), t, scope, null, null, CREATED))).toBe("backlog_ops_catchup_created");
  const ledger = backlogOpsLedgerTarget({ BACKLOG_OPS_LEDGER_BUCKET: "96bulls-ledger-000000000000", BACKLOG_OPS_LEDGER_REGION: "us-east-1" }, t);
  expect(backlogOpsLedgerEnv(xd, ledger)).toEqual({ INGEST_LEDGER_HOME_GUARD: "on", INGEST_LEDGER_BUCKET: "96bulls-ledger-000000000000", INGEST_LEDGER_REGION: "us-east-1" });
  expect(backlogOpsLedgerId(xd, ledger)).toMatch(/^ledger_[0-9a-f]{32}$/u);
});

const REARM_ENV = {
  BACKLOG_OPS_REARM_NAMESPACE: "sessions", BACKLOG_OPS_REARM_CRONJOB: "rearm-sweeper", BACKLOG_OPS_REARM_IMAGE_DIGESTS: `sha256:${"a".repeat(64)}`,
  BACKLOG_OPS_REARM_MAX_AGE_SECONDS: "900",
};

test("marker catch-up created_at and the sweeper expectation: required for the marker modes, refused for every other", () => {
  const now = 1_800_000_000_000;
  for (const mode of ["marker-dry", "marker-execute"] as const) {
    const d = backlogOpsDispatch(dispatchEnv(mode), true);
    expect(backlogOpsCatchupCreated({ BACKLOG_OPS_CATCHUP_CREATED_MS: String(CREATED) }, d, SINCE, now)).toBe(CREATED);
    for (const bad of ["", "0", "-1", "1.5", " 1", String(now), String(SINCE), String(SINCE - 1)])
      expect(codeSync(() => backlogOpsCatchupCreated({ BACKLOG_OPS_CATCHUP_CREATED_MS: bad }, d, SINCE, now))).toBe("backlog_ops_catchup_created");
    expect(codeSync(() => backlogOpsCatchupCreated({ BACKLOG_OPS_CATCHUP_CREATED_MS: String(CREATED) }, d, null, now))).toBe("backlog_ops_catchup_created");
    expect(backlogOpsRearm(REARM_ENV, d)).toEqual({ namespace: "sessions", cronJobName: "rearm-sweeper", imageDigests: [`sha256:${"a".repeat(64)}`], maxAgeMs: 900_000 });
    // No org list: the expectation never carries one (the receipt's storage scope says which orgs a pass covered).
    expect(backlogOpsRearm(REARM_ENV, d)).not.toHaveProperty("orgs");
    // The max age is capped at BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS (1800; production 900): the boundary is accepted.
    expect(BACKLOG_OPS_REARM_MAX_AGE_LIMIT_SECONDS).toBe(1800);
    expect(backlogOpsRearm({ ...REARM_ENV, BACKLOG_OPS_REARM_MAX_AGE_SECONDS: "1800" }, d)!.maxAgeMs).toBe(1_800_000);
    expect(backlogOpsRearm({ ...REARM_ENV, BACKLOG_OPS_REARM_MAX_AGE_SECONDS: "60" }, d)!.maxAgeMs).toBe(60_000);
    for (const [k, bad] of [["BACKLOG_OPS_REARM_MAX_AGE_SECONDS", "1801"], ["BACKLOG_OPS_REARM_MAX_AGE_SECONDS", "3600"], ["BACKLOG_OPS_REARM_MAX_AGE_SECONDS", "86400"],
      ["BACKLOG_OPS_REARM_NAMESPACE", ""], ["BACKLOG_OPS_REARM_NAMESPACE", "Sessions"], ["BACKLOG_OPS_REARM_CRONJOB", "-x"], ["BACKLOG_OPS_REARM_IMAGE_DIGESTS", ""],
      ["BACKLOG_OPS_REARM_IMAGE_DIGESTS", "sha256:abc"], ["BACKLOG_OPS_REARM_IMAGE_DIGESTS", `sha256:${"a".repeat(64)},sha256:${"a".repeat(64)}`],
      ["BACKLOG_OPS_REARM_MAX_AGE_SECONDS", "59"], ["BACKLOG_OPS_REARM_MAX_AGE_SECONDS", "86401"], ["BACKLOG_OPS_REARM_MAX_AGE_SECONDS", ""]] as const)
      expect(codeSync(() => backlogOpsRearm({ ...REARM_ENV, [k]: bad }, d))).toBe("backlog_ops_rearm_expectation");
  }
  for (const mode of BACKLOG_OPS_MODES.filter((m) => !m.startsWith("marker-"))) {
    const d = backlogOpsDispatch(dispatchEnv(mode), true);
    expect(backlogOpsCatchupCreated({}, d, SINCE, now)).toBeNull();
    expect(codeSync(() => backlogOpsCatchupCreated({ BACKLOG_OPS_CATCHUP_CREATED_MS: String(CREATED) }, d, SINCE, now))).toBe("backlog_ops_catchup_created");
    expect(backlogOpsRearm({}, d)).toBeNull();
    for (const k of Object.keys(REARM_ENV)) expect(codeSync(() => backlogOpsRearm({ [k]: (REARM_ENV as Record<string, string>)[k] }, d))).toBe("backlog_ops_rearm_unexpected");
  }
});

test("the credential step, marker stdin: the catch-up's fingerprint, the revision entries both receipts merged, the sweeper expectation, the ATTEST scope the run's", () => {
  const base = "/tmp/rt/backlog-ops-bound/";
  const env = { ...target, ...REARM_ENV, ...dispatchEnv("marker-execute"), RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_ORGS: ORG1 };
  const summary = { ...catchupOk, revisions: { failed: 0, rows: 4, slot_rows: 4000, merged: 4000 } };
  let raw = receipt("backfill-catchup-execute", BACKFILL, summary);
  let fullRaw = receipt("backfill-execute", FULL, { ...fullOk, revisions: { failed: 0, rows: 0, slot_rows: 4000, merged: 4000 } });
  const read = (p: string) => {
    if (p === base + "backfill/backlog-ops-receipt.json") return raw;
    if (p === base + "full/backlog-ops-receipt.json") return fullRaw;
    throw new Error("missing");
  };
  const d = backlogOpsDispatch(env, true);
  const got = backlogOpsMarkerStdin(env, d, read)!;
  expect(got).toEqual({ fingerprint: catchupOk.fingerprint, revisionsWritten: 2 * 4000,
    rearm: { bucket: target.BACKLOG_OPS_BUCKET, ledgerBucket: null, namespace: "sessions", cronJobName: "rearm-sweeper",
      imageDigests: [`sha256:${"a".repeat(64)}`], maxAgeMs: 900_000 } });
  const ledgerEnv = { ...env, BACKLOG_OPS_LEDGER_BUCKET: "96bulls-ledger-000000000000", BACKLOG_OPS_LEDGER_REGION: "us-east-1" };
  expect(backlogOpsMarkerStdin(ledgerEnv, d, read)!.rearm.ledgerBucket).toBe("96bulls-ledger-000000000000");
  // The ATTEST clause names another scope than the run's: refused before any credential.
  expect(codeSync(() => backlogOpsMarkerStdin({ ...env, BACKLOG_OPS_ORGS: ORG2 }, d, read))).toBe("backlog_ops_marker_attest_scope");
  // A dry run has no ATTEST clause; its scope is the run's by the bound receipts.
  const dryEnv = { ...env, ...dispatchEnv("marker-dry"), BACKLOG_OPS_STOP_DEPLOY_RUN: "", BACKLOG_OPS_QUIET_RUN: "" };
  expect(backlogOpsMarkerStdin(dryEnv, backlogOpsDispatch(dryEnv, true), read)).not.toBeNull();
  // A catch-up receipt without a whole fingerprint.
  for (const bad of [{ ...summary, fingerprint: undefined }, { ...summary, fingerprint: { ...catchupOk.fingerprint, slots_hash: -1 } },
    { ...summary, fingerprint: { ...catchupOk.fingerprint, revisions_count: "1" } }]) {
    raw = receipt("backfill-catchup-execute", BACKFILL, bad);
    expect(codeSync(() => backlogOpsMarkerStdin(env, d, read))).toBe("backlog_ops_bound_backfill_fingerprint");
  }
  // Either receipt without a whole revisions.merged.
  for (const bad of [{ ...summary, revisions: { failed: 0 } }, { ...summary, revisions: { failed: 0, merged: 1.5 } }, { ...summary, revisions: { failed: 0, merged: -1 } }]) {
    raw = receipt("backfill-catchup-execute", BACKFILL, bad);
    expect(codeSync(() => backlogOpsMarkerStdin(env, d, read))).toBe("backlog_ops_bound_backfill_population");
  }
  raw = receipt("backfill-catchup-execute", BACKFILL, summary);
  fullRaw = receipt("backfill-execute", FULL, { ...fullOk, revisions: { failed: 0 } });
  expect(codeSync(() => backlogOpsMarkerStdin(env, d, read))).toBe("backlog_ops_bound_backfill_population");
  fullRaw = receipt("backfill-execute", FULL, { ...fullOk, revisions: { failed: 0, rows: 0, slot_rows: 4000, merged: 4000 } });
  // The sweeper expectation is required.
  expect(codeSync(() => backlogOpsMarkerStdin({ ...env, BACKLOG_OPS_REARM_NAMESPACE: "" }, d, read))).toBe("backlog_ops_rearm_expectation");
  // Every other mode: none, and the expectation refused if set.
  expect(backlogOpsMarkerStdin({ ...target }, backlogOpsDispatch(dispatchEnv("drain-dry"), true), read)).toBeNull();
  expect(codeSync(() => backlogOpsMarkerStdin({ ...target, ...REARM_ENV }, backlogOpsDispatch(dispatchEnv("drain-dry"), true), read))).toBe("backlog_ops_rearm_unexpected");
  // The spawn: the evidence on stdin beside the URL, for the marker only; the catch-up created_at in argv.
  const aws = { accessKeyId: "ASIAEXAMPLEEXAMPLE", secretAccessKey: "s", sessionToken: "t" };
  const spawnEnv = { ...env, BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE), BACKLOG_OPS_CATCHUP_CREATED_MS: String(CREATED) };
  const spawn = backlogOpsChildSpawn(spawnEnv, d, aws, "postgresql://x", null, got);
  expect(JSON.parse(spawn.input!)).toEqual({ dbUrl: "postgresql://x", marker: got });
  expect(spawn.args).toContain("--catchup-created-ms");
  for (const k of Object.keys(REARM_ENV)) expect(spawn.env).not.toHaveProperty(k);
  expect(codeSync(() => backlogOpsChildSpawn(spawnEnv, d, aws, "postgresql://x"))).toBe("backlog_ops_marker_binding");
  expect(codeSync(() => backlogOpsChildSpawn({ ...target, BACKLOG_OPS_ORGS: ORG1 }, backlogOpsDispatch(dispatchEnv("drain-dry"), true), aws, null, null, got))).toBe("backlog_ops_marker_binding");
});

test("marker bound receipts: a marker-dry binds only when every org is ready or present, none refused or written, the stop absent", () => {
  const ok = (summary: unknown) => codeSync(() => checkBoundReceipt(receipt("marker-dry", DRY, summary), { mode: "marker-dry", sha, run: DRY }));
  expect(ok(markerDryOk)).toBeNull();
  expect(ok({ ...markerDryOk, orgs: 2, orgs_ready: 1, orgs_present: 1 })).toBeNull();
  for (const bad of [{ orgs_refused: 1, orgs_ready: 0 }, { stop: "present" }, { orgs_written: 1 }, { orgs_ready: 0 }, { orgs: 0, orgs_ready: 0 },
    { orgs: 2 }, { orgs: 1.5 }, { orgs_refused: undefined }])
    expect(ok({ ...markerDryOk, ...bad })).toBe("backlog_ops_marker_not_ready");
  expect(ok({ ...markerDryOk, mode: "execute" })).toBe("backlog_ops_bound_marker_receipt");
  expect(ok({ refused: "marker_scope" })).toBe("backlog_ops_bound_marker_refused");
  expect(codeSync(() => checkBoundReceipt(receipt("marker-dry", DRY, markerDryOk, 1), { mode: "marker-dry", sha, run: DRY }))).toBe("backlog_ops_bound_marker_receipt");
});

/** A marker-dry receipt that bound this catch-up / FULL pair (backlogOpsReceipt records it). */
const withPair = (raw: string, backfill: string, full: string) => JSON.stringify({ ...JSON.parse(raw), bound_runs: { backfill, full } });

test("marker receipts record their bound pair; no other mode's does", () => {
  const dry = backlogOpsDispatch(dispatchEnv("marker-dry"), true);
  expect(backlogOpsReceipt(dry, "9", 0, JSON.stringify(markerDryOk)).bound_runs).toEqual({ backfill: BACKFILL, full: FULL });
  expect(backlogOpsReceipt(backlogOpsDispatch(dispatchEnv("marker-execute"), true), "9", 0, "{}").bound_runs).toEqual({ backfill: BACKFILL, full: FULL });
  for (const mode of BACKLOG_OPS_MODES.filter((m) => !m.startsWith("marker-")))
    expect(backlogOpsReceipt(backlogOpsDispatch(dispatchEnv(mode), true), "9", 0, "{}")).not.toHaveProperty("bound_runs");
});

test("the credential step, marker: its catch-up and FULL exactly in scope, the catch-up's t the gate's, a refresh or full run never its BACKFILL", () => {
  const scoped = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }).id;
  const put = (raw: string, scope: string) => JSON.stringify({ ...JSON.parse(raw), scope });
  const base = "/tmp/rt/backlog-ops-bound/";
  const env = { ...dispatchEnv("marker-execute"), RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_ORGS: ORG1, BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE) };
  const files: Record<string, string | undefined> = {
    [base + "dry/backlog-ops-receipt.json"]: withPair(put(receipt("marker-dry", DRY, markerDryOk), scoped), BACKFILL, FULL),
    [base + "backfill/backlog-ops-receipt.json"]: put(receipt("backfill-catchup-execute", BACKFILL, catchupOk), scoped),
    [base + "full/backlog-ops-receipt.json"]: put(receipt("backfill-execute", FULL, fullOk), scoped),
  };
  const read = (p: string) => { const v = files[p]; if (v === undefined) throw new Error("missing"); return v; };
  const d = backlogOpsDispatch(env, true);
  const check = (e: Record<string, string> = env) => codeSync(() => checkBoundReceipts(e, backlogOpsDispatch(e, true), read));
  expect(check()).toBeNull();
  const swap = (kind: string, raw: string | undefined, e?: Record<string, string>) => {
    const path = base + kind + "/backlog-ops-receipt.json", old = files[path]; files[path] = raw;
    const c = check(e); files[path] = old; return c;
  };
  // The catch-up: another FULL's t, none, or not a catch-up at all.
  expect(swap("backfill", put(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, revisions_since_ms: SINCE - 1 }), scoped))).toBe("backlog_ops_bound_backfill_since");
  expect(check({ ...env, BACKLOG_OPS_REVISIONS_SINCE_MS: "" })).toBe("backlog_ops_revisions_since");
  expect(swap("backfill", put(receipt("backfill-refresh-execute", BACKFILL, refreshOk), scoped))).toBe("backlog_ops_bound_backfill_receipt");
  expect(swap("backfill", put(receipt("backfill-execute", BACKFILL, fullOk), scoped))).toBe("backlog_ops_bound_backfill_receipt");
  expect(swap("backfill", put(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, revisions: { failed: 2 } }), scoped))).toBe("backlog_ops_backfill_incomplete");
  // Exactly the scope: an unscoped (all-orgs) catch-up or FULL never stands in for a scoped marker.
  expect(swap("backfill", receipt("backfill-catchup-execute", BACKFILL, catchupOk))).toBe("backlog_ops_bound_backfill_scope");
  expect(swap("full", receipt("backfill-execute", FULL, fullOk))).toBe("backlog_ops_bound_backfill_scope");
  expect(swap("full", put(receipt("backfill-execute", FULL, fullOk), backlogOpsScope({ BACKLOG_OPS_ORGS: ORG2 }).id))).toBe("backlog_ops_bound_backfill_scope");
  // The DRY: not ready, another scope, or missing.
  expect(swap("dry", withPair(put(receipt("marker-dry", DRY, { ...markerDryOk, orgs_ready: 0, orgs_refused: 1 }), scoped), BACKFILL, FULL))).toBe("backlog_ops_marker_not_ready");
  expect(swap("dry", withPair(receipt("marker-dry", DRY, markerDryOk), BACKFILL, FULL))).toBe("backlog_ops_bound_marker_scope");
  // The DRY bound another catch-up / FULL pair (each fresh, valid and in scope on its own): refused; so is a dry
  // without its pair recorded, or with anything else there.
  const execWith = (bf: string, full: string) => ({ ...dispatchEnv("marker-execute", { BACKLOG_OPS_BACKFILL_RUN: bf, BACKLOG_OPS_FULL_BACKFILL_RUN: full,
    BACKLOG_OPS_CONFIRMATION: `MARKER-EXECUTE ${sha} DRY ${DRY} BACKFILL ${bf} FULL ${full} STOP ${STOP} QUIET ${QUIET} ATTEST ${MARKER_SCOPE()} ${ATTEST}` }),
    RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_ORGS: ORG1, BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE) });
  const other = { [base + "backfill/backlog-ops-receipt.json"]: put(receipt("backfill-catchup-execute", "555", catchupOk), scoped),
    [base + "full/backlog-ops-receipt.json"]: put(receipt("backfill-execute", "666", fullOk), scoped) };
  const saved = { ...files };
  Object.assign(files, other);
  expect(check(execWith("555", "666"))).toBe("backlog_ops_marker_dry_bindings");
  Object.assign(files, saved);
  expect(check()).toBeNull();
  for (const pair of [undefined, { backfill: BACKFILL }, { backfill: FULL, full: BACKFILL }, { backfill: BACKFILL, full: FULL, extra: "1" }, { backfill: Number(BACKFILL), full: Number(FULL) }])
    expect(swap("dry", JSON.stringify({ ...JSON.parse(put(receipt("marker-dry", DRY, markerDryOk), scoped)), bound_runs: pair }))).toBe("backlog_ops_marker_dry_bindings");
  expect(swap("dry", undefined)).toBe("backlog_ops_bound_dry_missing");
  // The ledger target must match its DRY's, the catch-up's and FULL's (the DRY is bound first).
  const ledgerEnv = { ...env, BACKLOG_OPS_BUCKET: target.BACKLOG_OPS_BUCKET, BACKLOG_OPS_LEDGER_BUCKET: "96bulls-ledger-000000000000", BACKLOG_OPS_LEDGER_REGION: "us-east-1" };
  expect(check(ledgerEnv)).toBe("backlog_ops_bound_marker_ledger");
  const ledgerId = backlogOpsLedgerId(d, backlogOpsLedgerTarget(ledgerEnv, backlogOpsTarget({ ...target })));
  const withLedger = (raw: string) => JSON.stringify({ ...JSON.parse(raw), ledger: ledgerId });
  expect(swap("dry", withLedger(files[base + "dry/backlog-ops-receipt.json"]!), ledgerEnv)).toBe("backlog_ops_bound_backfill_ledger");
  expect(d.mode).toBe("marker-execute");
});

test("gate, marker: a fresh catch-up as BACKFILL after FULL; an execute's DRY after that catch-up; t from FULL", async () => {
  for (const mode of ["marker-dry", "marker-execute"] as const) {
    let fullAt = 0;
    let catchupAt = 0;
    const r = await catchupGate(mode, (f) => { fullAt = Date.parse(f.bound[FULL].created_at); catchupAt = Date.parse(f.bound[BACKFILL].created_at); });
    expect((r as { revisionsSinceMs: number }).revisionsSinceMs).toBe(fullAt - BACKLOG_OPS_CATCHUP_MARGIN_MS);
    // The catch-up's created_at, from the API, for the tool's deadline and controls floor.
    expect((r as { catchupCreatedMs: number }).catchupCreatedMs).toBe(catchupAt);
    const cases: Array<[(f: Fixture) => void, string]> = [
      // The catch-up: under 3 h (the drain after the marker must bind it too), a catch-up by its run-name.
      [(f) => { f.bound[BACKFILL].created_at = hoursAgo(3.1); }, "backlog_ops_gate_backfill_run"],
      [(f) => { f.bound[BACKFILL].display_title = backlogOpsRunName("backfill-refresh-execute", sha); }, "backlog_ops_gate_backfill_run"],
      [(f) => { f.bound[BACKFILL].display_title = backlogOpsRunName("backfill-execute", sha); }, "backlog_ops_gate_backfill_run"],
      [(f) => { f.bound[BACKFILL].head_sha = "b".repeat(40); }, "backlog_ops_gate_backfill_run"],
      [(f) => { f.bound[BACKFILL].conclusion = "failure"; }, "backlog_ops_gate_backfill_run"],
      [(f) => { f.artifacts[BACKFILL] = 0; }, "backlog_ops_gate_backfill_artifact"],
      // FULL: a full run under 24 h, created before the catch-up.
      [(f) => { f.bound[FULL].created_at = hoursAgo(24.1); }, "backlog_ops_gate_full_run"],
      [(f) => { f.bound[FULL].display_title = backlogOpsRunName("backfill-catchup-execute", sha); }, "backlog_ops_gate_full_run"],
      [(f) => { f.bound[FULL].created_at = hoursAgo(1.5); }, "backlog_ops_gate_full_order"],
    ];
    for (const [m, want] of cases) expect(await catchupGate(mode, m)).toBe(want);
  }
  // The execute's DRY: a marker-dry, created after the catch-up.
  expect(await catchupGate("marker-execute", (f) => { f.bound[DRY].created_at = hoursAgo(2.5); })).toBe("backlog_ops_gate_order");
  expect(await catchupGate("marker-execute", (f) => { f.bound[DRY].display_title = backlogOpsRunName("backfill-catchup-dry", sha); })).toBe("backlog_ops_gate_dry_run");
});

// ---- rematerialize (T97 gap a; Khaliq "overdrive", relayed): the drain's --rematerialize recovery through the workflow ----
test("rematerialize: drain modes only, exactly 'on'; argv, receipt and confirmation byte-identical when off", () => {
  const t = backlogOpsTarget(target);
  const on = (mode: BacklogOpsMode, v: string, extra: Record<string, string> = {}) =>
    codeSync(() => backlogOpsDispatch(dispatchEnv(mode, { BACKLOG_OPS_REMATERIALIZE: v, ...extra }), true));
  expect(on("drain-dry", "on")).toBeNull();
  for (const v of ["ON", "true", "1", " on", "on "]) expect(on("drain-dry", v)).toBe("backlog_ops_rematerialize");
  for (const mode of ["backfill-dry", "export-dry", "export-execute", "backfill-catchup-dry", "marker-dry"] as BacklogOpsMode[])
    expect(on(mode, "on")).toBe("backlog_ops_rematerialize");
  // drain-dry: the flag on the argv, the field on the receipt.
  const dry = backlogOpsDispatch(dispatchEnv("drain-dry", { BACKLOG_OPS_REMATERIALIZE: "on" }), true);
  expect(backlogOpsToolArgs(dry, t).args).toContain("--rematerialize");
  expect(JSON.parse(JSON.stringify(backlogOpsReceipt(dry, DRY, 0, '{"mode":"dry_run"}'))).rematerialize).toBe(true);
  // Off: no flag, no receipt field, the confirmation unchanged.
  const off = backlogOpsDispatch(dispatchEnv("drain-dry"), true);
  expect(backlogOpsToolArgs(off, t).args).not.toContain("--rematerialize");
  expect("rematerialize" in backlogOpsReceipt(off, DRY, 0, '{"mode":"dry_run"}')).toBe(false);
  expect(backlogOpsDispatch(dispatchEnv("drain-execute"), true).confirmation).toBe(`DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} EXPORT ${EXPORT}`);
  // drain-execute with it on: the confirmation must end with REMATERIALIZE (typed by the dispatcher).
  const plain = `DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} EXPORT ${EXPORT}`;
  expect(on("drain-execute", "on", { BACKLOG_OPS_CONFIRMATION: plain })).toBe("backlog_ops_confirmation");
  expect(on("drain-execute", "on", { BACKLOG_OPS_CONFIRMATION: `${plain} REMATERIALIZE` })).toBeNull();
  const exec = backlogOpsDispatch(dispatchEnv("drain-execute", { BACKLOG_OPS_REMATERIALIZE: "on", BACKLOG_OPS_CONFIRMATION: `${plain} REMATERIALIZE` }), true);
  expect(backlogOpsToolArgs(exec, t).args).toContain("--rematerialize");
  // The DRY binding: a drain-execute requires its dry run to have recorded the same setting (absent field = off).
  const dryOn = JSON.stringify({ contract: BACKLOG_OPS_RECEIPT_CONTRACT, mode: "drain-dry", sha, run: DRY, exitCode: 0, rematerialize: true, summary: { mode: "dry_run", listed: 10 } });
  const dryOff = JSON.stringify({ contract: BACKLOG_OPS_RECEIPT_CONTRACT, mode: "drain-dry", sha, run: DRY, exitCode: 0, summary: { mode: "dry_run", listed: 10 } });
  const bind = (raw: string, want: boolean) => codeSync(() => checkBoundReceipt(raw, { mode: "drain-dry", sha, run: DRY, kind: "dry", rematerialize: want }));
  expect(bind(dryOn, true)).toBeNull();
  expect(bind(dryOff, false)).toBeNull();
  expect(bind(dryOff, true)).toBe("backlog_ops_bound_dry_rematerialize");
  expect(bind(dryOn, false)).toBe("backlog_ops_bound_dry_rematerialize");
});

test("the workflow passes the rematerialize input to the gate (and nowhere else)", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../.github/workflows/backlog-ops.yml", import.meta.url)), "utf8");
  expect(yml).toContain("      rematerialize:\n");
  expect(yml.match(/BACKLOG_OPS_REMATERIALIZE: \$\{\{ inputs\.rematerialize \}\}/g)?.length).toBe(1);
});

// ---- verify (T97 gap b): the drain's record-level proof through the workflow ----
test("verify-dry: dry only, the dry role and environment, read-only argv with no key or budget, the ledger routed, no database", () => {
  const t = backlogOpsTarget(target);
  const d = backlogOpsDispatch(dispatchEnv("verify-dry"), true);
  expect(backlogOpsEnvironment("verify-dry")).toBe(BACKLOG_OPS_DRY_ENVIRONMENT);
  expect(backlogOpsRole(d, t)).toBe(target.BACKLOG_OPS_DRY_ROLE_ARN);
  expect(backlogOpsToolArgs(d, t)).toEqual({ script: "scripts/buffered-drain.ts", args: ["--verify", "--bucket", target.BACKLOG_OPS_BUCKET, "--region", "us-east-1"], needsDb: false });
  expect(backlogOpsToolArgs(d, t, { orgs: [ORG1], id: "x" }).args).toEqual(["--verify", "--bucket", target.BACKLOG_OPS_BUCKET, "--region", "us-east-1", "--org", ORG1]);
  // The proof reads the revision index, which may live in the relocated ledger bucket.
  const ledger = { bucket: "example-ledger-bucket", region: "eu-west-1" };
  expect(backlogOpsLedgerEnv(d, ledger)).toEqual({ INGEST_LEDGER_HOME_GUARD: "on", INGEST_LEDGER_BUCKET: ledger.bucket, INGEST_LEDGER_REGION: ledger.region });
  expect(backlogOpsLedgerId(d, ledger)).toMatch(/^ledger_[0-9a-f]{32}$/u);
  // No execute exists; it refuses with its own code before anything else, even while executes are dormant.
  for (const enabled of [true, false]) expect(codeSync(() => backlogOpsDispatch({ BACKLOG_OPS_MODE: "verify-execute", BACKLOG_OPS_SHA: sha }, enabled))).toBe("backlog_ops_verify_dry_only");
  expect(codeSync(() => backlogOpsDispatch({ BACKLOG_OPS_MODE: "presence-execute", BACKLOG_OPS_SHA: sha }, true))).toBe("backlog_ops_presence_dry_only");
  // It binds nothing and takes none of the drain's options.
  for (const [k, v, code] of [["BACKLOG_OPS_DRY_RUN", DRY, "backlog_ops_dry_run"], ["BACKLOG_OPS_MAX_OBJECTS", "5", "backlog_ops_max_objects"],
    ["BACKLOG_OPS_REMATERIALIZE", "on", "backlog_ops_rematerialize"], ["BACKLOG_OPS_VERIFY_AFTER", "on", "backlog_ops_verify_after"],
    ["BACKLOG_OPS_CONFIRMATION", "VERIFY-DRY", "backlog_ops_confirmation"]] as const)
    expect(codeSync(() => backlogOpsDispatch(dispatchEnv("verify-dry", { [k]: v }), true))).toBe(code);
  // Its receipt is the tool's counts-only summary.
  const out = JSON.stringify({ mode: "verify", verify: { ok: false, orgs: 1, orgs_failed: 1, baseline: false, exact: 3, counts: { missing: 2, unexpected: 0 } } });
  expect(backlogOpsReceipt(d, "9", 1, out).summary).toEqual(JSON.parse(out));
});

test("verify_after: drain-execute only, exactly 'on', never with max_objects; typed, on the argv, and its verdict bound into the receipt", () => {
  const t = backlogOpsTarget(target);
  const plain = `DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} EXPORT ${EXPORT}`;
  const on = (mode: BacklogOpsMode, v: string, extra: Record<string, string> = {}) =>
    codeSync(() => backlogOpsDispatch(dispatchEnv(mode, { BACKLOG_OPS_VERIFY_AFTER: v, ...extra }), true));
  expect(on("drain-execute", "on", { BACKLOG_OPS_CONFIRMATION: `${plain} VERIFY_AFTER` })).toBeNull();
  expect(on("drain-execute", "on", { BACKLOG_OPS_CONFIRMATION: plain })).toBe("backlog_ops_confirmation");
  for (const v of ["ON", "true", "1", " on", "on "]) expect(on("drain-execute", v, { BACKLOG_OPS_CONFIRMATION: `${plain} VERIFY_AFTER` })).toBe("backlog_ops_verify_after");
  for (const mode of ["drain-dry", "backfill-dry", "export-execute", "marker-dry", "presence-dry"] as BacklogOpsMode[]) expect(on(mode, "on")).toBe("backlog_ops_verify_after");
  expect(on("drain-execute", "on", { BACKLOG_OPS_MAX_OBJECTS: "10", BACKLOG_OPS_CONFIRMATION: `${plain} VERIFY_AFTER` })).toBe("backlog_ops_verify_after");
  // With rematerialize too: both typed, in that order.
  expect(on("drain-execute", "on", { BACKLOG_OPS_REMATERIALIZE: "on", BACKLOG_OPS_CONFIRMATION: `${plain} REMATERIALIZE VERIFY_AFTER` })).toBeNull();
  const d = backlogOpsDispatch(dispatchEnv("drain-execute", { BACKLOG_OPS_VERIFY_AFTER: "on", BACKLOG_OPS_CONFIRMATION: `${plain} VERIFY_AFTER` }), true);
  expect(backlogOpsToolArgs(d, t).args).toContain("--verify-after");
  const drained = { mode: "execute", listed: 2, objects: { drained: 2 } };
  const pass = backlogOpsReceipt(d, "9", 0, JSON.stringify({ ...drained, verify: { ok: true, orgs: 1, orgs_failed: 0, exact: 4, counts: { missing: 0 } } }));
  expect(pass).toMatchObject({ verify_after: true, verified: true, exitCode: 0 });
  // A failed proof (the tool exits 1), a missing one, or a refused run: never verified.
  expect(backlogOpsReceipt(d, "9", 1, JSON.stringify({ ...drained, verify: { ok: false, orgs: 1, orgs_failed: 1, counts: { missing: 2 } } }))).toMatchObject({ verify_after: true, verified: false });
  expect(backlogOpsReceipt(d, "9", 0, JSON.stringify(drained))).toMatchObject({ verify_after: true, verified: false });
  expect(backlogOpsReceipt(d, "9", 1, JSON.stringify({ refused: "chunk_invalid" }))).toMatchObject({ verify_after: true, verified: false });
  // Off: argv, receipt and confirmation byte-identical to before.
  const off = backlogOpsDispatch(dispatchEnv("drain-execute"), true);
  expect(off.confirmation).toBe(plain);
  expect(backlogOpsToolArgs(off, t).args).not.toContain("--verify-after");
  const offReceipt = backlogOpsReceipt(off, "9", 0, JSON.stringify(drained));
  expect("verify_after" in offReceipt || "verified" in offReceipt).toBe(false);
});

test("the workflow passes the four re-arm variables to the marker modes only, and no re-arm secret at all", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../.github/workflows/backlog-ops.yml", import.meta.url)), "utf8");
  expect(yml).not.toContain("BACKLOG_OPS_REARM_ORGS");
  expect(yml).not.toMatch(/secrets\.BACKLOG_OPS_REARM/u);
  for (const k of ["NAMESPACE", "CRONJOB", "IMAGE_DIGESTS", "MAX_AGE_SECONDS"])
    expect(yml).toContain(`BACKLOG_OPS_REARM_${k}: \${{ startsWith(inputs.mode, 'marker-') && vars.BACKLOG_OPS_REARM_${k} || '' }}`);
  expect(yml.split("\n").filter((l) => /^\s+BACKLOG_OPS_REARM_[A-Z_]+:/u.test(l))).toHaveLength(4);
});

test("the workflow offers verify-dry and passes the verify_after input to the gate (and nowhere else)", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../.github/workflows/backlog-ops.yml", import.meta.url)), "utf8");
  expect(yml).toContain("      verify_after:\n");
  expect(yml.match(/BACKLOG_OPS_VERIFY_AFTER: \$\{\{ inputs\.verify_after \}\}/g)?.length).toBe(1);
  // verify-dry gets no database URL, no presence session, no Path B and no re-arm configuration (none of its prefixes match).
  for (const l of yml.split("\n").filter((l) => /^\s+(SUPABASE_MIGRATION_OWNER_URL|SESSION_PRESENCE_SESSION|BACKLOG_OPS_NO_HEAD_PARITY_|BACKLOG_OPS_REARM_)/u.test(l)))
    expect(l).not.toMatch(/verify/u);
});

test("verify-dry's child: no database (refused if given), no stdin, the guard on, the drain tool in --verify mode", () => {
  const env = { ...target, PATH: "/usr/bin", HOME: "/h", GITHUB_TOKEN: "ghs_x" };
  const aws = { accessKeyId: "ASIAEXAMPLEEXAMPLE", secretAccessKey: "s", sessionToken: "t" };
  const d = backlogOpsDispatch(dispatchEnv("verify-dry"));
  expect(codeSync(() => backlogOpsChildSpawn(env, d, aws, "postgresql://x"))).toBe("backlog_ops_db_binding");
  const child = backlogOpsChildSpawn(env, d, aws, null);
  expect(child.input).toBeNull();
  expect(child.args[0]).toEndWith("scripts/buffered-drain.ts");
  expect(child.args.slice(1)).toEqual(["--verify", "--bucket", target.BACKLOG_OPS_BUCKET, "--region", "us-east-1"]);
  expect(Object.keys(child.env).sort()).toEqual(["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "HOME", "INGEST_LEDGER_HOME_GUARD", "PATH"]);
});

test("a proof run is green only on an affirmative verify.ok: backlogOpsRun end to end (mocked STS and child, no credentials)", async () => {
  const xml = "<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId><SecretAccessKey>secret</SecretAccessKey>" +
    `<SessionToken>token</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`;
  const fetcher = (async (url: string) => url.startsWith("https://token.example/") ? new Response(JSON.stringify({ value: "a.b.c" })) : new Response(xml)) as unknown as typeof fetch;
  const temps: string[] = [];
  const plain = `DRAIN-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} EXPORT ${EXPORT}`;
  const run = async (mode: "verify-dry" | "drain-execute", code: number, stdout: string) => {
    const temp = mkdtempSync(join(tmpdir(), "backlog-ops-proof-")); temps.push(temp);
    if (mode === "drain-execute") {
      for (const [kind, raw] of [["dry", receipt("drain-dry", DRY, { mode: "dry_run", listed: 1 })], ["backfill", receipt("backfill-execute", BACKFILL, backfillOk)],
        ["export", receipt("export-execute", EXPORT, exportOk)]] as const) {
        mkdirSync(join(temp, "backlog-ops-bound", kind), { recursive: true });
        writeFileSync(join(temp, "backlog-ops-bound", kind, "backlog-ops-receipt.json"), raw);
      }
    }
    const env: Record<string, string> = {
      ...target, ...dispatchEnv(mode, mode === "drain-execute" ? { BACKLOG_OPS_VERIFY_AFTER: "on", BACKLOG_OPS_CONFIRMATION: `${plain} VERIFY_AFTER` } : {}),
      GITHUB_SHA: sha, GITHUB_RUN_ID: "77", RUNNER_TEMP: temp, PATH: "/usr/bin",
      ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "req",
    };
    let spawned: ChildSpec | null = null;
    const exit = await backlogOpsRun(env, { fetcher, runChild: async (c) => { spawned = c; return { code, stdout }; } });
    const saved = JSON.parse(readFileSync(join(temp, "backlog-ops-out", "backlog-ops-receipt.json"), "utf8"));
    return { exit, saved, spawned: spawned as ChildSpec | null };
  };
  const ok = JSON.stringify({ mode: "verify", verify: { ok: true, orgs: 1, orgs_failed: 0, exact: 2, counts: { missing: 0 } } });
  const drained = { mode: "execute", listed: 1, objects: { drained: 1 } };
  const saved = { log: console.log };
  console.log = () => {};
  try {
    // verify-dry: green only with verify.ok true; empty stdout, no verify field, ok false or a non-boolean ok all fail,
    // and the persisted receipt carries the effective nonzero exit.
    const green = await run("verify-dry", 0, ok + "\n");
    expect(green.spawned!.args.slice(1, 2)).toEqual(["--verify"]);
    expect([green.exit, green.saved.exitCode]).toEqual([0, 0]);
    for (const out of ["", JSON.stringify({ mode: "verify" }), JSON.stringify({ mode: "verify", verify: { ok: false, orgs: 1 } }), JSON.stringify({ mode: "verify", verify: { ok: 1 } }), "not json"]) {
      const r = await run("verify-dry", 0, out);
      expect([r.exit, r.saved.exitCode]).toEqual([1, 1]);
    }
    // A child failure keeps its own code.
    expect((await run("verify-dry", 2, ok)).saved.exitCode).toBe(2);
    // drain-execute with verify_after: green only with verify.ok true; a missing proof is a failed run, verified false.
    const dg = await run("drain-execute", 0, JSON.stringify({ ...drained, verify: { ok: true, orgs: 1, counts: { missing: 0 } } }));
    expect(dg.spawned!.args).toContain("--verify-after");
    expect([dg.exit, dg.saved.exitCode, dg.saved.verified]).toEqual([0, 0, true]);
    for (const out of ["", JSON.stringify(drained), JSON.stringify({ ...drained, verify: { ok: false, orgs: 1 } })]) {
      const r = await run("drain-execute", 0, out);
      expect([r.exit, r.saved.exitCode, r.saved.verify_after, r.saved.verified]).toEqual([1, 1, true, false]);
    }
  } finally {
    console.log = saved.log;
    for (const t of temps) rmSync(t, { recursive: true, force: true });
  }
  // Not a proof run: a plain drain-execute's receipt and exit are as before (no verify field needed).
  const d = backlogOpsDispatch(dispatchEnv("drain-execute"), true);
  expect(backlogOpsReceipt(d, "9", 0, JSON.stringify(drained)).exitCode).toBe(0);
});

test("empty-ledger marker binds only its dry, the exact org digest and every indexed result", () => {
  const csv = `${ORG2},${ORG1}`;
  const scope = backlogOpsScope({ BACKLOG_OPS_ORGS: csv });
  const confirmation = `MARKER-EXECUTE ${sha} DRY ${DRY} EMPTY-LEDGER STOP ${STOP} QUIET ${QUIET} ATTEST ${scope.id} ${ATTEST}`;
  const input = {
    ...target, ...REARM_ENV, ...dispatchEnv("marker-execute"), RUNNER_TEMP: "/synthetic-runner",
    BACKLOG_OPS_ORGS: csv, BACKLOG_OPS_BACKFILL_RUN: "", BACKLOG_OPS_FULL_BACKFILL_RUN: "", BACKLOG_OPS_CONFIRMATION: confirmation,
  };
  const d = backlogOpsDispatch(input, true);
  expect(backlogOpsBindings(d)).toEqual([{ run: DRY, kind: "dry", mode: "marker-dry" }]);
  expect(backlogOpsRevisionsSince(input, d)).toBeNull();
  expect(backlogOpsCatchupCreated(input, d, null)).toBeNull();
  expect(backlogOpsToolArgs(d, backlogOpsTarget(input), scope).args).toContain("--empty-ledger");
  expect(codeSync(() => backlogOpsDispatch({ ...input, BACKLOG_OPS_CONFIRMATION: confirmation.replace(" EMPTY-LEDGER", "") }, true)))
    .toBe("backlog_ops_confirmation");
  expect(codeSync(() => backlogOpsMarkerStdin({ ...input, BACKLOG_OPS_ORGS: ORG1 }, d, () => { throw new Error("unexpected"); })))
    .toBe("backlog_ops_marker_attest_scope");
  expect(backlogOpsMarkerStdin(input, d, () => { throw new Error("unexpected"); })).not.toHaveProperty("fingerprint");

  const summary = { ...markerDryOk, sql: "empty", orgs: 2, orgs_present: 1,
    org_results: { org_0: { verdict: "ready" }, org_1: { verdict: "present" } } };
  const dry = backlogOpsDispatch({ ...dispatchEnv("marker-dry"), BACKLOG_OPS_BACKFILL_RUN: "", BACKLOG_OPS_FULL_BACKFILL_RUN: "" }, true);
  const bind = (s: unknown, scopeId = scope.id) => checkBoundReceipts(input, d, (p) => {
    expect(p).toContain("/dry/");
    return JSON.stringify(backlogOpsReceipt(dry, DRY, 0, JSON.stringify(s), scopeId));
  });
  expect(() => bind(summary)).not.toThrow();
  expect(codeSync(() => bind({ ...summary, sql: "unchanged" }))).toBe("backlog_ops_marker_not_ready");
  expect(codeSync(() => bind({ ...summary, org_results: { org_0: { verdict: "ready" }, org_2: { verdict: "present" } } })))
    .toBe("backlog_ops_marker_not_ready");
  expect(codeSync(() => bind(summary, MARKER_SCOPE()))).toBe("backlog_ops_bound_marker_scope");
});


test("the GitHub gate for an empty-ledger marker requires its dry and reads no FULL or catch-up runs", async () => {
  const fixture = githubFixture("marker-execute");
  const env = dispatchEnv("marker-execute", {
    BACKLOG_OPS_BACKFILL_RUN: "", BACKLOG_OPS_FULL_BACKFILL_RUN: "",
    BACKLOG_OPS_CONFIRMATION: `MARKER-EXECUTE ${sha} DRY ${DRY} EMPTY-LEDGER STOP ${STOP} QUIET ${QUIET} ATTEST ${MARKER_SCOPE()} ${ATTEST}`,
  });
  delete fixture.bound[BACKFILL];
  delete fixture.bound[FULL];
  const got = await backlogOpsGithubGate({ ...context, ...env }, githubGet(fixture), false, { enabled: true });
  expect(got.catchupCreatedMs).toBeNull();
  expect(got.revisionsSinceMs).toBeNull();
});

// ---- admission-quiet-dry ----

/** The stop deploy's window as the gate outputs it, and a readback inside it (createdOn = stop_at). */
const STOP_CREATED = Date.parse("2026-12-08T10:00:00.000Z"), STOP_UPDATED = STOP_CREATED + 600_000;
const STOP_ON = "2026-12-08T10:04:30.123Z";
const stopEnv = { BACKLOG_OPS_STOP_RUN_CREATED_MS: String(STOP_CREATED), BACKLOG_OPS_STOP_RUN_UPDATED_MS: String(STOP_UPDATED), BACKLOG_OPS_STOP_RUN_SHA: STOP_SHA };
/** The stopping deployment and version (test UUIDs), as the readback records them and the live Worker must still be. */
const LIVE = { deploymentId: "00000000-0000-4000-8000-00000000d001", versionId: "00000000-0000-4000-8000-00000000d002" };
const CF_TOKEN = "cf-read-token-fixture-0000000000";
const readback = (over: Record<string, unknown> = {}) => JSON.stringify({ status: BACKLOG_OPS_STOP_READBACK_STATUS, phase: "step-4-async-on",
  ...LIVE, createdOn: STOP_ON, bindingCount: 12,
  profileSha256: "e".repeat(64), at: "2026-12-08T10:05:10.000Z", sourceCommit: STOP_SHA, providerWrites: 0, credentialsPersisted: false, ...over });
const quietSummary = (verdict: "pass" | "fail") => ({ mode: "dry_run", gate: "quiet_observation", verdict, guarantee: "observed_quiet", stop_at: Date.parse(STOP_ON), quiet_seconds: 600, read1_at: 1, read2_at: 2, orgs: 1,
  org_results: { org_1: { verdict, reason: verdict === "pass" ? "none" : "claim_after_stop", claims_after_stop: verdict === "pass" ? 0 : 1, commits_after_stop: 2,
    inflight_finishers: 2, outbox_r1: 5, outbox_r2: 5, stage_r1: 6, stage_r2: 6, uncommitted_recent: 0, stale_uncommitted: 1, last_activity_ms: 3 } },
  totals: { claims_after_stop: verdict === "pass" ? 0 : 1, orgs_pass: verdict === "pass" ? 1 : 0, orgs_fail: verdict === "pass" ? 0 : 1, last_activity_ms: 3 } });

test("admission-quiet dispatch: dry only, no confirmation or bound run; stop_deploy_run required (a run id, never a typed time); quiet_seconds 300..1800, default 600", () => {
  const on = (extra: Record<string, string>, mode: BacklogOpsMode = "admission-quiet-dry") => codeSync(() => backlogOpsDispatch(dispatchEnv(mode, extra), true));
  const d = backlogOpsDispatch(dispatchEnv("admission-quiet-dry"), true);
  expect([d.stopDeployRun, d.quietSeconds, d.dryRun, d.backfillRun, d.fullBackfillRun, d.exportRun, d.confirmation])
    .toEqual([STOP, BACKLOG_OPS_QUIET_DEFAULT_SECONDS, null, null, null, null, ""]);
  // Not dormant: a dry mode runs whatever the switch says.
  expect(codeSync(() => backlogOpsDispatch(dispatchEnv("admission-quiet-dry"), false))).toBeNull();
  expect(backlogOpsDispatch(dispatchEnv("admission-quiet-dry", { BACKLOG_OPS_QUIET_SECONDS: "300" })).quietSeconds).toBe(300);
  expect(backlogOpsDispatch(dispatchEnv("admission-quiet-dry", { BACKLOG_OPS_QUIET_SECONDS: "1800" })).quietSeconds).toBe(1800);
  for (const q of ["299", "1801", "0", "0600", "600s", "1e3", " 600", "-600", "600.0", "60"]) expect(on({ BACKLOG_OPS_QUIET_SECONDS: q })).toBe("backlog_ops_quiet_seconds");
  // The stop is a run id only: missing, a typed time (ISO, date, epoch seconds with a fraction) or any non-digit refuses.
  for (const r of ["", "0", "-1", "2026-12-08T10:00:00Z", "2026-12-08", "1733652000.5", "10:00", "now", "666 ", "6".repeat(21)])
    expect(on({ BACKLOG_OPS_STOP_DEPLOY_RUN: r })).toBe("backlog_ops_stop_deploy_run");
  // No other binding and no confirmation.
  expect(on({ BACKLOG_OPS_DRY_RUN: DRY })).toBe("backlog_ops_dry_run");
  expect(on({ BACKLOG_OPS_BACKFILL_RUN: BACKFILL })).toBe("backlog_ops_backfill_run");
  expect(on({ BACKLOG_OPS_FULL_BACKFILL_RUN: FULL })).toBe("backlog_ops_full_backfill_run");
  expect(on({ BACKLOG_OPS_EXPORT_RUN: EXPORT })).toBe("backlog_ops_export_run");
  expect(on({ BACKLOG_OPS_CONFIRMATION: `ADMISSION-QUIET-DRY ${sha}` })).toBe("backlog_ops_confirmation");
  expect(on({ BACKLOG_OPS_MAX_OBJECTS: "5" })).toBe("backlog_ops_max_objects");
  // Every other mode refuses either input set.
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m !== "admission-quiet-dry")) {
    expect(on({ BACKLOG_OPS_QUIET_SECONDS: "600" }, mode)).toBe("backlog_ops_quiet_seconds");
    // marker-execute binds the stop deploy too (its own test, below).
    if (mode === "marker-execute") continue;
    expect(on({ BACKLOG_OPS_STOP_DEPLOY_RUN: STOP }, mode)).toBe("backlog_ops_stop_deploy_run");
    expect("stopDeployRun" in backlogOpsDispatch(dispatchEnv(mode), true)).toBe(false);
  }
  // admission-quiet-dry takes no quiet_run (that is marker-execute's binding of one).
  expect(on({ BACKLOG_OPS_QUIET_RUN: QUIET })).toBe("backlog_ops_quiet_run");
  // There is no execute, under either name.
  for (const mode of ["admission-quiet-execute", "admission-execute"])
    expect(codeSync(() => backlogOpsDispatch({ BACKLOG_OPS_MODE: mode, BACKLOG_OPS_SHA: sha }, true))).toBe("backlog_ops_admission_dry_only");
  expect(backlogOpsEnvironment("admission-quiet-dry")).toBe(BACKLOG_OPS_DRY_ENVIRONMENT);
  expect(backlogOpsRole(d, backlogOpsTarget(target))).toBe(target.BACKLOG_OPS_DRY_ROLE_ARN);
  expect(backlogOpsBindings(d)).toEqual([]);
});

test("admission-quiet argv: dry run, the Locker bucket and region (inbox LIST), stop_at, the quiet window, the 45 s statement timeout, then 1..64 sorted orgs; the read-only database; no ledger variable; no token reaches the tool", () => {
  const t = backlogOpsTarget(target);
  const d = backlogOpsDispatch(dispatchEnv("admission-quiet-dry", { BACKLOG_OPS_QUIET_SECONDS: "900" }), true);
  expect(backlogOpsToolArgs(d, t, backlogOpsScope({ BACKLOG_OPS_ORGS: `${ORG2},${ORG1}` }), null, null, null, STOP_AT)).toEqual({
    script: "scripts/admission-quiet.ts",
    args: ["--dry-run", "--bucket", target.BACKLOG_OPS_BUCKET, "--region", "us-east-1", "--stop-at-ms", String(STOP_AT), "--quiet-seconds", "900",
      "--statement-timeout-ms", "45000", "--org", ORG1, "--org", ORG2],
    needsDb: true,
  });
  const many = Array.from({ length: 64 }, (_, i) => `${String(i).padStart(8, "0")}-2222-4333-8444-555555555555`);
  expect(backlogOpsToolArgs(d, t, backlogOpsScope({ BACKLOG_OPS_ORGS: many.join(",") }), null, null, null, STOP_AT).args.filter((a) => a === "--org").length).toBe(64);
  expect(codeSync(() => backlogOpsScope({ BACKLOG_OPS_ORGS: [...many, `${"9".repeat(8)}-2222-4333-8444-555555555555`].join(",") }))).toBe("backlog_ops_scope");
  expect(codeSync(() => backlogOpsToolArgs(d, t, backlogOpsScope({}), null, null, null, STOP_AT))).toBe("backlog_ops_admission_scope");
  // stop_at: required here, refused everywhere else.
  for (const bad of [null, 0, -1, 1.5]) expect(codeSync(() => backlogOpsToolArgs(d, t, backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }), null, null, null, bad))).toBe("backlog_ops_stop_readback");
  expect(codeSync(() => backlogOpsToolArgs(backlogOpsDispatch(dispatchEnv("drain-dry")), t, undefined, null, null, null, STOP_AT))).toBe("backlog_ops_stop_unexpected");
  // A hand-built quiet window outside the bounds never reaches the argv.
  expect(codeSync(() => backlogOpsToolArgs({ ...d, quietSeconds: 60 }, t, backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }), null, null, null, STOP_AT))).toBe("backlog_ops_quiet_seconds");
  expect(backlogOpsLedgerEnv(d, { bucket: "x-ledger-bucket", region: "us-east-1" })).toEqual({});
  expect(backlogOpsLedgerId(d, { bucket: "x-ledger-bucket", region: "us-east-1" })).toBe("none");
  // The child: the database URL alone on stdin, the AWS session but no ledger guard, no session.
  const url = `postgresql://${P.owner}.${P.project}:pw@${P.host}:${P.port}/${P.database}?sslmode=verify-full`;
  const env = { ...target, ...stopEnv, BACKLOG_OPS_ORGS: ORG1, PATH: "/usr/bin", HOME: "/h", GITHUB_TOKEN: "ghs_x", BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: CF_TOKEN };
  const aws = { accessKeyId: "ASIAEXAMPLEEXAMPLE", secretAccessKey: "s", sessionToken: "t" };
  expect(codeSync(() => backlogOpsChildSpawn(env, d, aws, null, null, null, STOP_AT))).toBe("backlog_ops_db_binding");
  expect(codeSync(() => backlogOpsChildSpawn(env, d, aws, toolDbUrl(url), "5e551011-fa11-4ce5-9d00-0000000000c3", null, STOP_AT))).toBe("backlog_ops_session_binding");
  const child = backlogOpsChildSpawn(env, d, aws, toolDbUrl(url), null, null, STOP_AT);
  expect(child.args[0]).toEndWith("scripts/admission-quiet.ts");
  expect(JSON.parse(child.input!)).toEqual({ dbUrl: toolDbUrl(url) });
  expect(Object.keys(child.env).sort()).toEqual(["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "HOME", "PATH"]);
});

test("admission-quiet stop_at: from the stop deploy's readback createdOn, inside the gate's window and at its commit; never a typed time; nothing for other modes", () => {
  const d = backlogOpsDispatch(dispatchEnv("admission-quiet-dry"), true);
  const now = STOP_UPDATED + 3600_000;
  const w = backlogOpsStopWindow(stopEnv, d, now)!;
  expect(w).toEqual({ createdMs: STOP_CREATED, updatedMs: STOP_UPDATED, sha: STOP_SHA });
  expect(backlogOpsStopAtFromReadback(readback(), w, now)).toEqual({ stopAtMs: Date.parse(STOP_ON), deploymentId: LIVE.deploymentId, versionId: LIVE.versionId });
  // The window is the gate's output only: required here, shape-checked, and refused for every other mode.
  for (const [k, v] of [["BACKLOG_OPS_STOP_RUN_CREATED_MS", ""], ["BACKLOG_OPS_STOP_RUN_CREATED_MS", "2026-12-08T10:00:00Z"], ["BACKLOG_OPS_STOP_RUN_UPDATED_MS", String(STOP_CREATED)],
    ["BACKLOG_OPS_STOP_RUN_UPDATED_MS", String(now + 1)], ["BACKLOG_OPS_STOP_RUN_SHA", "x".repeat(40)], ["BACKLOG_OPS_STOP_RUN_SHA", ""]] as const)
    expect(codeSync(() => backlogOpsStopWindow({ ...stopEnv, [k]: v }, d, now))).toBe("backlog_ops_stop_window");
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m !== "admission-quiet-dry" && m !== "marker-execute")) {
    expect(backlogOpsStopWindow({}, { mode })).toBeNull();
    for (const k of Object.keys(stopEnv)) expect(codeSync(() => backlogOpsStopWindow({ [k]: "1" }, { mode }))).toBe("backlog_ops_stop_unexpected");
  }
  const cases: Array<[string, string]> = [
    [readback({ status: "PRIVATE_INGEST_LIVE_TRANSITION_PASS" }), "backlog_ops_stop_readback"],
    [readback({ createdOn: null }), "backlog_ops_stop_readback"],
    [readback({ createdOn: STOP_CREATED }), "backlog_ops_stop_readback"],
    [readback({ createdOn: "Tue, 08 Dec 2026 10:04:30 GMT" }), "backlog_ops_stop_readback"],
    [readback({ at: undefined }), "backlog_ops_stop_readback"],
    // The live stop is checked against these: a readback without them binds nothing.
    [readback({ deploymentId: undefined }), "backlog_ops_stop_readback"],
    [readback({ versionId: "v1" }), "backlog_ops_stop_readback"],
    ["not json", "backlog_ops_stop_readback"],
    ["[]", "backlog_ops_stop_readback"],
    [readback({ sourceCommit: sha }), "backlog_ops_stop_readback_commit"],
    [readback({ sourceCommit: null }), "backlog_ops_stop_readback_commit"],
    // A deploy whose live deployment predates the run (it created none) is not the stop.
    [readback({ createdOn: new Date(STOP_CREATED - 1).toISOString() }), "backlog_ops_stop_readback_window"],
    [readback({ createdOn: "2026-12-08T10:06:00.000Z" }), "backlog_ops_stop_readback_window"],
    [readback({ at: new Date(STOP_UPDATED + 1000).toISOString() }), "backlog_ops_stop_readback_window"],
  ];
  for (const [raw, want] of cases) expect(codeSync(() => backlogOpsStopAtFromReadback(raw, w, now))).toBe(want);
  // GitHub's updated_at is whole seconds: a readback in the run's last second is inside the window.
  expect(backlogOpsStopAtFromReadback(readback({ at: new Date(STOP_UPDATED + 999).toISOString() }), w, now).stopAtMs).toBe(Date.parse(STOP_ON));
  // stop_at in the future refuses.
  expect(codeSync(() => backlogOpsStopAtFromReadback(readback(), { ...w }, Date.parse(STOP_ON)))).toBe("backlog_ops_stop_readback_window");
  // The credential step reads the downloaded file from the fixed path, or refuses.
  const temp = mkdtempSync(join(tmpdir(), "backlog-ops-stop-"));
  try {
    const env = { ...stopEnv, RUNNER_TEMP: temp };
    expect(codeSync(() => backlogOpsStopAt(env, d, undefined, now))).toBe("backlog_ops_stop_readback");
    mkdirSync(join(temp, "backlog-ops-bound", "stop"), { recursive: true });
    writeFileSync(join(temp, "backlog-ops-bound", "stop", "private-ingest-readback.json"), readback());
    expect(backlogOpsStopAt(env, d, undefined, now)).toEqual({ stopAtMs: Date.parse(STOP_ON), ...LIVE, stopRunCreatedMs: STOP_CREATED });
    expect(backlogOpsStopAt({ RUNNER_TEMP: temp }, backlogOpsDispatch(dispatchEnv("drain-dry")), undefined, now)).toBeNull();
  } finally { rmSync(temp, { recursive: true, force: true }); }
});

test("admission-quiet receipts: counts only (no org id), green only on verdict pass, the stop deploy recorded; never bound by another run", () => {
  const d = backlogOpsDispatch(dispatchEnv("admission-quiet-dry"), true);
  const scope = backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }).id;
  const pass = backlogOpsReceipt(d, "9", 0, JSON.stringify(quietSummary("pass")), scope);
  expect([pass.exitCode, pass.stop_deploy_run, pass.scope, pass.ledger, pass.gate]).toEqual([0, STOP, scope, "none", "quiet_observation"]);
  // Even a refused run says what it is: an observation, never a fence.
  expect(backlogOpsReceipt(d, "9", 1, JSON.stringify({ refused: "sqlstate_57014" }), scope).gate).toBe("quiet_observation");
  expect(JSON.stringify(pass)).not.toContain("strict");
  expect(pass.summary).toEqual(quietSummary("pass"));
  const raw = JSON.stringify(pass);
  // (ORG1's first group is also the test sha's prefix, so its tail is checked instead.)
  for (const id of [ORG1, ORG1.slice(9), ORG2]) expect(raw).not.toContain(id);
  // A fail exits 1; a pass verdict is needed even when the child exits 0; a refusal stays a failure.
  expect(backlogOpsReceipt(d, "9", 1, JSON.stringify(quietSummary("fail")), scope).exitCode).toBe(1);
  for (const out of [JSON.stringify(quietSummary("fail")), JSON.stringify({ ...quietSummary("pass"), verdict: true }), JSON.stringify({ ...quietSummary("pass"), verdict: "passed" }),
    JSON.stringify({ refused: "sqlstate_57014" }), "", "x"])
    expect(backlogOpsReceipt(d, "9", 0, out, scope).exitCode).toBe(1);
  // The verdict is a lowercase code: "PASS" is not one, so it never reaches a receipt.
  expect(codeSync(() => backlogOpsReceipt(d, "9", 0, JSON.stringify({ ...quietSummary("pass"), verdict: "PASS" }), scope))).toBe("backlog_ops_receipt_string");
  // An org id in the tool's line refuses the receipt (the credential step then records a refusal).
  expect(codeSync(() => backlogOpsReceipt(d, "9", 0, JSON.stringify({ ...quietSummary("pass"), org_results: { [ORG1]: { claims_after_stop: 0 } } }), scope))).toBe("backlog_ops_receipt_key");
  expect(codeSync(() => backlogOpsReceipt(d, "9", 0, JSON.stringify({ ...quietSummary("pass"), org: ORG1 }), scope))).toBe("backlog_ops_receipt_string");
  // No other mode's receipt carries the field.
  expect("stop_deploy_run" in backlogOpsReceipt(backlogOpsDispatch(dispatchEnv("drain-dry")), "9", 0, "{}")).toBe(false);
  expect("gate" in backlogOpsReceipt(backlogOpsDispatch(dispatchEnv("drain-dry")), "9", 0, "{}")).toBe(false);
  expect(codeSync(() => checkBoundReceipt(raw, { mode: "admission-quiet-dry", sha, run: "9" }))).toBe("backlog_ops_bound_admission_receipt");
});

test("gate, admission-quiet: the stop deploy is a successful deploy-private-ingest-worker deploy on main under 24 h old with one readback; its window from the API only", async () => {
  const f = githubFixture("admission-quiet-dry");
  const got = await backlogOpsGithubGate({ ...context, ...dispatchEnv("admission-quiet-dry") }, githubGet(f), true, { enabled: true });
  expect(got.stop).toEqual({ createdMs: Date.parse(f.stop.created_at), updatedMs: Date.parse(f.stop.updated_at), sha: STOP_SHA });
  expect([got.revisionsSinceMs, got.catchupCreatedMs, got.environment]).toEqual([null, null, BACKLOG_OPS_DRY_ENVIRONMENT]);
  // Every other mode but marker-execute (its own test, below) reads no stop run.
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m !== "admission-quiet-dry" && m !== "marker-execute")) {
    const seen: string[] = [];
    const r = await backlogOpsGithubGate({ ...context, ...dispatchEnv(mode) }, githubGet(githubFixture(mode), seen), true, { enabled: true });
    expect(r.stop).toBeNull();
    expect(seen.some((p) => p.includes(`/runs/${STOP}`))).toBe(false);
  }
  const old = new Date(Date.now() - 25 * 3600_000).toISOString();
  const cases: Array<[(f: Fixture) => void, string]> = [
    [(f) => { f.stop.path = BACKLOG_OPS_WORKFLOW; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.path = ".github/workflows/ingest-org-admission-repair.yml"; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.conclusion = "failure"; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.status = "in_progress"; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.head_branch = "dev"; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.event = "push"; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.id = 667; }, "backlog_ops_gate_stop_run"],
    // A plan run, or a title for another commit, is not the deploy.
    [(f) => { f.stop.display_title = `private-ingest plan ${STOP_SHA}`; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.display_title = backlogOpsStopRunName(sha); }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.actor.login = "relay-bot"; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.created_at = old; f.stop.updated_at = new Date(Date.parse(old) + 600_000).toISOString(); }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.updated_at = f.stop.created_at; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.updated_at = new Date(Date.now() + 3600_000).toISOString(); }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stop.created_at = "yesterday"; }, "backlog_ops_gate_stop_run"],
    [(f) => { f.stopArtifacts = []; }, "backlog_ops_gate_stop_artifact"],
    [(f) => { f.stopArtifacts.push({ name: BACKLOG_OPS_STOP_READBACK_ARTIFACT, expired: false }); }, "backlog_ops_gate_stop_artifact"],
    [(f) => { f.stopArtifacts[0]!.expired = true; }, "backlog_ops_gate_stop_artifact"],
    [(f) => { f.stopArtifacts[0]!.name = BACKLOG_OPS_RECEIPT_ARTIFACT; }, "backlog_ops_gate_stop_artifact"],
  ];
  for (const [mutate, want] of cases) expect(await gate("admission-quiet-dry", mutate)).toBe(want);
  // A rerun of the deploy (attempt 2) still names one readback and is accepted.
  expect(await gate("admission-quiet-dry", (f) => { f.stop.run_attempt = 2; })).toBeNull();
  // The gate refuses a typed time before any GitHub read.
  const seen: string[] = [];
  expect(await gate("admission-quiet-dry", () => {}, { BACKLOG_OPS_STOP_DEPLOY_RUN: "2026-12-08T10:00:00Z" }, true, seen)).toBe("backlog_ops_stop_deploy_run");
  expect(seen).toEqual([]);
});

test("workflow: admission-quiet-dry's inputs, the readback download, the window from the recheck outputs, the owner URL, and no typed time", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../" + BACKLOG_OPS_WORKFLOW, import.meta.url)), "utf8");
  const code_ = yml.split("\n").filter((l) => !l.trimStart().startsWith("#")).join("\n");
  expect(yml).toMatch(/\n      stop_deploy_run:\n        description: [^\n]+\n        type: string\n        default: ""\n/u);
  expect(yml).toMatch(/\n      quiet_seconds:\n        description: [^\n]+\n        type: string\n        default: ""\n/u);
  expect(yml).toContain("BACKLOG_OPS_STOP_DEPLOY_RUN: ${{ inputs.stop_deploy_run }}");
  expect(yml).toContain("BACKLOG_OPS_QUIET_SECONDS: ${{ inputs.quiet_seconds }}");
  // No input carries a time: stop_at comes from the readback, its window from the gate.
  expect(code_).not.toMatch(/inputs\.[a-z_]*(stop_at|time|created)/u);
  for (const k of ["created_ms", "updated_ms", "sha"]) {
    expect(yml).toContain(`BACKLOG_OPS_STOP_RUN_${k.toUpperCase()}: \${{ steps.recheck.outputs.stop_run_${k} }}`);
    expect(code_.match(new RegExp(`stop_run_${k}`, "gu"))?.length).toBe(1);
  }
  const dl = yml.indexOf("      - name: Download the stop deploy's live readback (admission-quiet-dry, marker-execute)");
  expect(dl).toBeGreaterThan(yml.indexOf("id: recheck"));
  expect(dl).toBeLessThan(yml.indexOf("run: bun scripts/backlog-ops.ts"));
  expect(yml.slice(dl, dl + 500)).toContain([
    "        if: inputs.mode == 'admission-quiet-dry' || inputs.mode == 'marker-execute'",
    "        uses: actions/download-artifact@v4",
    "        with:",
    `          name: ${BACKLOG_OPS_STOP_READBACK_ARTIFACT}`,
    "          path: ${{ runner.temp }}/backlog-ops-bound/stop",
    "          repository: ${{ github.repository }}",
    "          run-id: ${{ inputs.stop_deploy_run }}",
  ].join("\n"));
  // The live stop check's tokens: the read-only Cloudflare secret and the job's GITHUB_TOKEN, this mode only, in the
  // tool step only (the child's environment is an allowlist).
  expect(yml).toContain("          BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: ${{ (inputs.mode == 'admission-quiet-dry' || inputs.mode == 'marker-execute') && secrets.BACKLOG_OPS_CLOUDFLARE_READ_TOKEN || '' }}\n");
  expect(yml).toContain("          GITHUB_TOKEN: ${{ (inputs.mode == 'admission-quiet-dry' || inputs.mode == 'marker-execute') && github.token || '' }}\n");
  expect(code_.match(/BACKLOG_OPS_CLOUDFLARE_READ_TOKEN/g)?.length).toBe(2);
  // The tool step is capped for this mode (settle + 30 min quiet + 15 min slack + the stop checks).
  const tool = yml.indexOf("      - name: Run the backlog tool (the only step holding the DB secret or the role session)");
  expect(yml.slice(tool, yml.indexOf("        env:", tool))).toContain("        timeout-minutes: ${{ inputs.mode == 'admission-quiet-dry' && 50 || 355 }}\n");
  // The proof job runs both admission-quiet test files; every admission-quiet file is in both path filters.
  expect(yml).toContain("          bun test --timeout 300000 ./src/session-ingest/__tests__/admission-quiet.test.ts\n          bun test --timeout 300000 ./src/session-ingest/__tests__/admission-quiet.pglite.test.ts\n");
  for (const f of ["scripts/admission-quiet.ts", "src/session-ingest/admission-quiet.ts", "src/session-ingest/admission-stop.ts", "src/session-ingest/__tests__/admission-quiet*"])
    expect(yml.split("\n").filter((l) => l === `      - ${f}`).length).toBe(2);
});

// ---- admission-quiet-dry: the stop covers the scope and stays in force ----

/** A fake Cloudflare API for the ingest Worker: the current deployment, its version and the stop binding. */
function cloudflare(state: { deploymentId: string; versionId: string; stopped: string | null; extra?: unknown[]; status?: number }) {
  const calls: string[] = [];
  const fetcher = (async (url: string, init?: RequestInit) => {
    calls.push(url);
    expect((init?.headers as Record<string, string>).Authorization).toBe(`Bearer ${CF_TOKEN}`);
    if (state.status) return new Response("{}", { status: state.status });
    if (url.endsWith("/deployments"))
      return new Response(JSON.stringify({ success: true, result: { deployments: [{ id: state.deploymentId, versions: [{ version_id: state.versionId, percentage: 100 }] }] } }));
    if (url.endsWith(`/versions/${state.versionId}`))
      return new Response(JSON.stringify({ success: true, result: { id: state.versionId, resources: { bindings: [
        { name: "INGEST_ACCEPTANCE", type: "plain_text", text: "buffered" },
        ...(state.stopped === null ? [] : [{ name: "INGEST_HTTP_ADMISSION_STOPPED_ORGS", type: "plain_text", text: state.stopped }]),
        ...(state.extra ?? [])] } } }));
    return new Response("{}", { status: 404 });
  }) as unknown as typeof fetch;
  return { fetcher, calls };
}

test("live stop: the bound deploy must still be live and must stop every scoped org; an idle org under a generic readback fails", async () => {
  const live = await readLiveStop(CF_TOKEN, cloudflare({ ...LIVE, stopped: `${ORG2},${ORG1}` }).fetcher);
  expect(live).toEqual({ ...LIVE, stoppedOrgs: [ORG2, ORG1], fenceMirror: null });
  expect(codeSync(() => checkLiveStop(live, LIVE, [ORG1]))).toBeNull();
  expect(codeSync(() => checkLiveStop(live, LIVE, [ORG1, ORG2]))).toBeNull();
  // The lander's control: a valid readback of a deploy whose stop list does not name the (idle) org.
  const other = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
  expect(codeSync(() => checkLiveStop(live, LIVE, [ORG1, other]))).toBe("backlog_ops_stop_scope");
  const none = await readLiveStop(CF_TOKEN, cloudflare({ ...LIVE, stopped: null }).fetcher);
  expect(none.stoppedOrgs).toBeNull();
  expect(codeSync(() => checkLiveStop(none, LIVE, [ORG1]))).toBe("backlog_ops_stop_scope");
  expect(codeSync(() => checkLiveStop(live, LIVE, []))).toBe("backlog_ops_stop_scope");
  // Another deployment or version is live: the stop bound is not the one in force.
  expect(codeSync(() => checkLiveStop({ ...live, versionId: "00000000-0000-4000-8000-00000000d0ff" }, LIVE, [ORG1]))).toBe("backlog_ops_stop_superseded");
  expect(codeSync(() => checkLiveStop({ ...live, deploymentId: "00000000-0000-4000-8000-00000000d0ff" }, LIVE, [ORG1]))).toBe("backlog_ops_stop_superseded");
  // Misshapen or failed reads refuse with fixed codes.
  const bad = async (st: Parameters<typeof cloudflare>[0]) => code(() => readLiveStop(CF_TOKEN, cloudflare(st).fetcher));
  expect(await bad({ ...LIVE, stopped: ORG1, status: 403 })).toBe("backlog_ops_stop_live_read");
  expect(await bad({ ...LIVE, stopped: `${ORG1},not-an-org` })).toBe("backlog_ops_stop_live_shape");
  expect(await bad({ ...LIVE, stopped: ORG1, extra: [{ name: "INGEST_HTTP_ADMISSION_STOPPED_ORGS", type: "plain_text", text: ORG1 }] })).toBe("backlog_ops_stop_live_shape");
  expect(await bad({ ...LIVE, stopped: null, extra: [{ name: "INGEST_HTTP_ADMISSION_STOPPED_ORGS", type: "secret_text" }] })).toBe("backlog_ops_stop_live_shape");
  // The stop-by-marker flag alone never counts.
  const marker = await readLiveStop(CF_TOKEN, cloudflare({ ...LIVE, stopped: null, extra: [{ name: "INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER", type: "plain_text", text: "true" }] }).fetcher);
  expect(codeSync(() => checkLiveStop(marker, LIVE, [ORG1]))).toBe("backlog_ops_stop_scope");
});

test("later deploys: a later successful or unfinished deploy-private-ingest-worker deploy refuses; a plan, a failed deploy or an earlier run does not", async () => {
  const created = Date.parse("2026-12-08T10:00:00Z");
  const run = (o: Record<string, unknown>) => ({ id: 900, display_title: `private-ingest deploy ${STOP_SHA}`, head_sha: STOP_SHA, status: "completed", conclusion: "success",
    created_at: "2026-12-08T11:00:00Z", ...o });
  const check = (runs: unknown[], total = runs.length) => {
    const paths: string[] = [];
    return code(async () => { await requireNoLaterStopDeploy(async (p) => { paths.push(p); return { total_count: total, workflow_runs: runs }; }, P.repository, STOP, created); })
      .then((c) => ({ c, paths }));
  };
  const ok = await check([run({ id: Number(STOP), created_at: "2026-12-08T10:00:00Z" }), run({ display_title: `private-ingest plan ${STOP_SHA}` }),
    run({ conclusion: "failure" }), run({ conclusion: "cancelled" }), run({ created_at: "2026-12-08T09:00:00Z" })]);
  expect(ok.c).toBeNull();
  expect(ok.paths).toEqual([`/repos/${P.repository}/actions/workflows/deploy-private-ingest-worker.yml/runs?per_page=100&created=${encodeURIComponent(">=2026-12-08T10:00:00Z")}`]);
  expect((await check([run({})])).c).toBe("backlog_ops_stop_later_deploy");
  // A deploy for another commit counts too; so does one still queued or running.
  expect((await check([run({ display_title: `private-ingest deploy ${sha}` })])).c).toBe("backlog_ops_stop_later_deploy");
  expect((await check([run({ status: "in_progress", conclusion: null })])).c).toBe("backlog_ops_stop_later_deploy");
  expect((await check([run({ status: "queued", conclusion: null })])).c).toBe("backlog_ops_stop_later_deploy");
  expect((await check([run({ display_title: 7 })])).c).toBe("backlog_ops_stop_later_deploy");
  expect((await check([run({ conclusion: "failure" })], 101)).c).toBe("backlog_ops_stop_runs_truncated");
  // The gate refuses one too.
  expect(await gate("admission-quiet-dry", (f) => { f.stopLater.push(run({ created_at: new Date().toISOString() })); })).toBe("backlog_ops_stop_later_deploy");
  expect(await gate("admission-quiet-dry", (f) => { f.stopLater.push(run({ created_at: new Date().toISOString(), conclusion: "failure" })); })).toBeNull();
  // marker-execute: ANY later deploy attempt refuses, failed and cancelled included (it may have changed the Worker).
  const strict = (runs: unknown[]) => code(async () => { await requireNoLaterStopDeploy(async () => ({ total_count: runs.length, workflow_runs: runs }), P.repository, STOP, created, true); });
  expect(await strict([run({ conclusion: "failure" })])).toBe("backlog_ops_stop_later_deploy");
  expect(await strict([run({ conclusion: "cancelled" })])).toBe("backlog_ops_stop_later_deploy");
  expect(await strict([run({ conclusion: "timed_out" })])).toBe("backlog_ops_stop_later_deploy");
  expect(await strict([run({ display_title: `private-ingest plan ${STOP_SHA}` }), run({ id: Number(STOP), created_at: "2026-12-08T10:00:00Z" }),
    run({ created_at: "2026-12-08T09:00:00Z" })])).toBeNull();          // plans, the stop itself and earlier runs still pass
});

test("marker-execute's operate job holds the ingest deploy's concurrency group; every other mode does not", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../.github/workflows/backlog-ops.yml", import.meta.url)), "utf8");
  const deploy = readFileSync(fileURLToPath(new URL("../../../.github/workflows/deploy-private-ingest-worker.yml", import.meta.url)), "utf8");
  expect(deploy).toMatch(/concurrency:\n  group: private-ingest-production\n/u);
  const operate = yml.slice(yml.indexOf("\n  operate:\n"));
  expect(operate).toContain("group: ${{ inputs.mode == 'marker-execute' && 'private-ingest-production' || format('backlog-ops-operate-{0}', github.run_id) }}");
  expect(operate.indexOf("concurrency:")).toBeLessThan(operate.indexOf("steps:"));
});

test("the read-only Cloudflare token: admission-quiet-dry only, shape-checked, never in an error; a stop check failing after read 2 fails the receipt", () => {
  const d = backlogOpsDispatch(dispatchEnv("admission-quiet-dry"), true);
  expect(backlogOpsCloudflareToken({ BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: CF_TOKEN }, d)).toBe(CF_TOKEN);
  for (const bad of ["", "short", "has space in the token value", "x".repeat(201)])
    expect(codeSync(() => backlogOpsCloudflareToken({ BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: bad }, d))).toBe("backlog_ops_stop_live_token");
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m !== "admission-quiet-dry" && m !== "marker-execute")) {
    expect(backlogOpsCloudflareToken({}, { mode })).toBeNull();
    expect(codeSync(() => backlogOpsCloudflareToken({ BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: CF_TOKEN }, { mode }))).toBe("backlog_ops_stop_live_token_unexpected");
  }
  const pass = backlogOpsReceipt(d, "9", 0, JSON.stringify(quietSummary("pass")));
  expect(backlogOpsWithStopInForce(pass, null)).toEqual({ ...pass, stop_in_force: true });
  expect(backlogOpsWithStopInForce(pass, "backlog_ops_stop_superseded")).toEqual({ ...pass, stop_in_force: false, stop_refused: "backlog_ops_stop_superseded", exitCode: 1 });
  expect(backlogOpsWithStopInForce(pass, "Error: secret host x").stop_refused).toBe("backlog_ops_stop_live_failed");
  expect(codeSync(() => backlogOpsWithStopInForce(backlogOpsReceipt(backlogOpsDispatch(dispatchEnv("drain-dry")), "9", 0, "{}"), null))).toBe("backlog_ops_stop_unexpected");
});

test("backlogOpsRun, admission-quiet-dry: the stop is checked before the tool and after its read 2; an idle org under a generic readback never runs; tokens never reach the tool", async () => {
  const xml = "<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId><SecretAccessKey>secret</SecretAccessKey>" +
    `<SessionToken>token</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`;
  const fetcher = (async (url: string) => url.startsWith("https://token.example/") ? new Response(JSON.stringify({ value: "a.b.c" })) : new Response(xml)) as unknown as typeof fetch;
  const now = Date.now(), created = now - 2 * 3600_000, stopOn = created + 240_000;
  const url = `postgresql://${P.owner}.${P.project}:pw@${P.host}:${P.port}/${P.database}?sslmode=verify-full`;
  const temps: string[] = [];
  const run = async (o: { scope?: string; stopped?: string; during?: (st: { versionId: string; laterDeploy: boolean }) => void; childCode?: number } = {}) => {
    const temp = mkdtempSync(join(tmpdir(), "backlog-ops-quiet-")); temps.push(temp);
    mkdirSync(join(temp, "backlog-ops-bound", "stop"), { recursive: true });
    writeFileSync(join(temp, "backlog-ops-bound", "stop", "private-ingest-readback.json"), JSON.stringify({ status: BACKLOG_OPS_STOP_READBACK_STATUS, ...LIVE,
      createdOn: new Date(stopOn).toISOString(), at: new Date(stopOn + 30_000).toISOString(), sourceCommit: STOP_SHA }));
    const state = { ...LIVE, stopped: o.stopped ?? ORG1, laterDeploy: false };
    const cf = cloudflare(state as never);
    const ghPaths: string[] = [];
    const github = async (p: string) => { ghPaths.push(p); return { total_count: 1, workflow_runs: state.laterDeploy
      ? [{ id: 901, display_title: `private-ingest deploy ${STOP_SHA}`, status: "completed", conclusion: "success", created_at: new Date().toISOString() }]
      : [{ id: Number(STOP), display_title: `private-ingest deploy ${STOP_SHA}`, status: "completed", conclusion: "success", created_at: new Date(created).toISOString() }] }; };
    let spawned: ChildSpec | null = null;
    const env: Record<string, string> = { ...target, ...dispatchEnv("admission-quiet-dry"), BACKLOG_OPS_ORGS: o.scope ?? ORG1,
      BACKLOG_OPS_STOP_RUN_CREATED_MS: String(created), BACKLOG_OPS_STOP_RUN_UPDATED_MS: String(created + 600_000), BACKLOG_OPS_STOP_RUN_SHA: STOP_SHA,
      BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: CF_TOKEN, GITHUB_TOKEN: "ghs_fixture", SUPABASE_MIGRATION_OWNER_URL: url,
      GITHUB_SHA: sha, GITHUB_RUN_ID: "77", RUNNER_TEMP: temp, PATH: "/usr/bin",
      ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "req" };
    const result = await backlogOpsRun(env, { fetcher, cloudflare: cf.fetcher, github, runChild: async (c) => {
      spawned = c;
      o.during?.(state);
      return { code: o.childCode ?? 0, stdout: JSON.stringify(quietSummary(o.childCode ? "fail" : "pass")) + "\n" };
    } }).then((c) => ({ c }), (e) => ({ refused: (e as { code?: string }).code }));
    let saved: Record<string, any> | null = null;
    try { saved = JSON.parse(readFileSync(join(temp, "backlog-ops-out", "backlog-ops-receipt.json"), "utf8")); } catch { /* none */ }
    return { result, saved, spawned: spawned as ChildSpec | null, cfCalls: cf.calls.length, ghPaths };
  };
  const saved = console.log;
  console.log = () => {};
  try {
    const ok = await run();
    expect([ok.result, ok.saved!.exitCode, ok.saved!.stop_in_force, ok.saved!.stop_deploy_run]).toEqual([{ c: 0 }, 0, true, STOP]);
    // Checked twice: before the tool and after it (deployments + version each time), and GitHub twice.
    expect([ok.cfCalls, ok.ghPaths.length]).toEqual([4, 2]);
    // Neither token, nor the GitHub token, reaches the tool; it gets the AWS session for its inbox LIST.
    expect(Object.keys(ok.spawned!.env).sort()).toEqual(["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "PATH"]);
    expect(JSON.stringify(ok.spawned)).not.toContain(CF_TOKEN);
    // The lander's control: an idle org, a valid generic readback, but the live stop does not name it: refused, the tool never runs.
    const idle = await run({ scope: ORG1, stopped: ORG2 });
    expect([idle.result, idle.spawned, idle.saved]).toEqual([{ refused: "backlog_ops_stop_scope" }, null, null]);
    // A redeploy during the reads, or a later deploy: the receipt records it and the run fails.
    const moved = await run({ during: (st) => { st.versionId = "00000000-0000-4000-8000-00000000d0ff"; } });
    expect([moved.result, moved.saved!.exitCode, moved.saved!.stop_in_force, moved.saved!.stop_refused]).toEqual([{ c: 1 }, 1, false, "backlog_ops_stop_superseded"]);
    const later = await run({ during: (st) => { st.laterDeploy = true; } });
    expect([later.result, later.saved!.stop_in_force, later.saved!.stop_refused]).toEqual([{ c: 1 }, false, "backlog_ops_stop_later_deploy"]);
  } finally {
    console.log = saved;
    for (const t of temps) rmSync(t, { recursive: true, force: true });
  }
});

// ---- marker-execute: the live stop binding (STOP <stop_deploy_run> QUIET <quiet_run>, re-proved before the write) ----

const MIRROR_ON = [{ name: "INGEST_S3_FENCE_MIRROR", type: "plain_text", text: "on" }];

test("marker-execute dispatch: stop_deploy_run and quiet_run required, typed as STOP <s> QUIET <q> right before ATTEST; quiet_run refused on every other mode", () => {
  const ok = (e: Record<string, string>) => codeSync(() => backlogOpsDispatch(e, true));
  const scopeId = MARKER_SCOPE();
  // The empty-ledger variant: EMPTY-LEDGER, then STOP and QUIET, then ATTEST.
  const empty = { BACKLOG_OPS_BACKFILL_RUN: "", BACKLOG_OPS_FULL_BACKFILL_RUN: "" };
  const emptyConf = `MARKER-EXECUTE ${sha} DRY ${DRY} EMPTY-LEDGER STOP ${STOP} QUIET ${QUIET} ATTEST ${scopeId} ${ATTEST}`;
  expect(backlogOpsDispatch(dispatchEnv("marker-execute", { ...empty, BACKLOG_OPS_CONFIRMATION: emptyConf }), true).confirmation).toBe(emptyConf);
  expect(backlogOpsConfirmation({ mode: "marker-execute", sha, dryRun: DRY, backfillRun: null, exportRun: null, attestScope: scopeId, stopDeployRun: STOP, quietRun: QUIET }))
    .toBe(emptyConf);
  // Both inputs required and digits only.
  for (const v of ["", "0", "-1", "2026-12-08T10:00:00Z", "7 ", "7".repeat(21)]) {
    expect(ok(dispatchEnv("marker-execute", { BACKLOG_OPS_STOP_DEPLOY_RUN: v }))).toBe("backlog_ops_stop_deploy_run");
    expect(ok(dispatchEnv("marker-execute", { BACKLOG_OPS_QUIET_RUN: v }))).toBe("backlog_ops_quiet_run");
  }
  // The quiet run is a run of this workflow: never also the DRY (or another binding).
  expect(ok(dispatchEnv("marker-execute", { BACKLOG_OPS_QUIET_RUN: DRY }))).toBe("backlog_ops_bindings");
  expect(ok(dispatchEnv("marker-execute", { BACKLOG_OPS_QUIET_RUN: FULL }))).toBe("backlog_ops_bindings");
  // The confirmation must name exactly these runs, in this place.
  const head = `MARKER-EXECUTE ${sha} DRY ${DRY} BACKFILL ${BACKFILL} FULL ${FULL}`, tail = `ATTEST ${scopeId} ${ATTEST}`;
  for (const c of [`${head} ${tail}`, `${head} STOP ${STOP} ${tail}`, `${head} QUIET ${QUIET} ${tail}`, `${head} QUIET ${QUIET} STOP ${STOP} ${tail}`,
    `${head} STOP ${QUIET} QUIET ${STOP} ${tail}`, `${head} STOP 999 QUIET ${QUIET} ${tail}`, `${head} STOP ${STOP} QUIET 999 ${tail}`,
    `${head} ${tail} STOP ${STOP} QUIET ${QUIET}`, `${head} stop ${STOP} quiet ${QUIET} ${tail}`, `MARKER-EXECUTE ${sha} DRY ${DRY} STOP ${STOP} QUIET ${QUIET} BACKFILL ${BACKFILL} FULL ${FULL} ${tail}`])
    expect(ok(dispatchEnv("marker-execute", { BACKLOG_OPS_CONFIRMATION: c }))).toBe("backlog_ops_confirmation");
  // The empty-ledger order: EMPTY-LEDGER before STOP, not after.
  expect(ok(dispatchEnv("marker-execute", { ...empty, BACKLOG_OPS_CONFIRMATION: `MARKER-EXECUTE ${sha} DRY ${DRY} STOP ${STOP} QUIET ${QUIET} EMPTY-LEDGER ${tail}` })))
    .toBe("backlog_ops_confirmation");
  // marker-dry and every mode but marker-execute refuse quiet_run; marker-dry refuses stop_deploy_run too.
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m !== "marker-execute")) {
    expect(ok(dispatchEnv(mode, { BACKLOG_OPS_QUIET_RUN: QUIET }))).toBe("backlog_ops_quiet_run");
    expect("quietRun" in backlogOpsDispatch(dispatchEnv(mode), true)).toBe(false);
  }
  expect(ok(dispatchEnv("marker-dry", { BACKLOG_OPS_STOP_DEPLOY_RUN: STOP }))).toBe("backlog_ops_stop_deploy_run");
  // The bindings of this workflow are unchanged: the quiet run is checked on its own (gate and credential step).
  expect(backlogOpsBindings(backlogOpsDispatch(dispatchEnv("marker-execute"), true)).map((b) => b.kind)).toEqual(["dry", "backfill", "full"]);
  // Every other mode's confirmation is unchanged (no STOP or QUIET).
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m.endsWith("-execute") && m !== "marker-execute"))
    expect(backlogOpsDispatch(dispatchEnv(mode), true).confirmation).not.toMatch(/ (STOP|QUIET) /u);
});

test("marker-execute: the stop window and the read-only Cloudflare token are required (fail closed while the secret is unset); marker-dry takes neither", () => {
  const d = backlogOpsDispatch(dispatchEnv("marker-execute"), true);
  const now = STOP_UPDATED + 3600_000;
  expect(backlogOpsStopWindow(stopEnv, d, now)).toEqual({ createdMs: STOP_CREATED, updatedMs: STOP_UPDATED, sha: STOP_SHA });
  expect(codeSync(() => backlogOpsStopWindow({}, d, now))).toBe("backlog_ops_stop_window");
  expect(backlogOpsCloudflareToken({ BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: CF_TOKEN }, d)).toBe(CF_TOKEN);
  expect(codeSync(() => backlogOpsCloudflareToken({}, d))).toBe("backlog_ops_stop_live_token");
  const dry = backlogOpsDispatch(dispatchEnv("marker-dry"), true);
  expect(codeSync(() => backlogOpsStopWindow(stopEnv, dry, now))).toBe("backlog_ops_stop_unexpected");
  expect(codeSync(() => backlogOpsCloudflareToken({ BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: CF_TOKEN }, dry))).toBe("backlog_ops_stop_live_token_unexpected");
  // stop_at never reaches the marker tool.
  expect(codeSync(() => backlogOpsToolArgs(d, backlogOpsTarget(target), backlogOpsScope({ BACKLOG_OPS_ORGS: ORG1 }), null, null, CREATED, STOP_AT)))
    .toBe("backlog_ops_stop_unexpected");
});

test("gate, marker-execute: the stop deploy as for admission-quiet-dry, and a fresh admission-quiet-dry by the same dispatcher after it, with one receipt", async () => {
  const f = githubFixture("marker-execute");
  const seen: string[] = [];
  const got = await backlogOpsGithubGate({ ...context, ...dispatchEnv("marker-execute") }, githubGet(f, seen), true, { enabled: true });
  expect(got.stop).toEqual({ createdMs: Date.parse(f.stop.created_at), updatedMs: Date.parse(f.stop.updated_at), sha: STOP_SHA });
  expect(seen).toContain(`/repos/${P.repository}/actions/runs/${QUIET}`);
  expect(seen).toContain(`/repos/${P.repository}/actions/runs/${QUIET}/artifacts?per_page=100`);
  // The empty-ledger variant checks both too.
  const emptyEnv = dispatchEnv("marker-execute", { BACKLOG_OPS_BACKFILL_RUN: "", BACKLOG_OPS_FULL_BACKFILL_RUN: "",
    BACKLOG_OPS_CONFIRMATION: `MARKER-EXECUTE ${sha} DRY ${DRY} EMPTY-LEDGER STOP ${STOP} QUIET ${QUIET} ATTEST ${MARKER_SCOPE()} ${ATTEST}` });
  expect(await gate("marker-execute", (x) => { x.bound[QUIET].conclusion = "failure"; }, emptyEnv)).toBe("backlog_ops_gate_quiet_run");
  expect(await gate("marker-execute", (x) => { x.stopArtifacts = []; }, emptyEnv)).toBe("backlog_ops_gate_stop_artifact");
  const other = { ...P.automationDispatcher, type: "User" };
  const cases: Array<[(x: Fixture) => void, string]> = [
    // The stop deploy: exactly admission-quiet-dry's checks.
    [(x) => { x.stop.conclusion = "failure"; }, "backlog_ops_gate_stop_run"],
    [(x) => { x.stop.display_title = `private-ingest plan ${STOP_SHA}`; }, "backlog_ops_gate_stop_run"],
    [(x) => { x.stopArtifacts = []; }, "backlog_ops_gate_stop_artifact"],
    [(x) => { x.stopLater.push({ id: 901, display_title: backlogOpsStopRunName(STOP_SHA), status: "completed", conclusion: "success", created_at: new Date().toISOString() }); },
      "backlog_ops_stop_later_deploy"],
    // The quiet run.
    [(x) => { x.bound[QUIET].actor = { ...other }; x.bound[QUIET].triggering_actor = { ...other }; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].actor.login = "relay-bot"; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].display_title = backlogOpsRunName("marker-dry", sha); }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].display_title = backlogOpsRunName("admission-quiet-dry", "b".repeat(40)); }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].head_sha = "b".repeat(40); }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].path = BACKLOG_OPS_STOP_WORKFLOW; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].run_attempt = 2; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].status = "in_progress"; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].conclusion = "failure"; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].event = "push"; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].head_branch = "dev"; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].id = 778; }, "backlog_ops_gate_quiet_run"],
    // Too old, in the future, or created before (or with) the stop run.
    [(x) => { x.bound[QUIET].created_at = hoursAgo(24.1); }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].created_at = new Date(Date.now() + 3600_000).toISOString(); }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].created_at = hoursAgo(3); }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].created_at = x.stop.created_at; }, "backlog_ops_gate_quiet_run"],
    [(x) => { x.bound[QUIET].created_at = "yesterday"; }, "backlog_ops_gate_quiet_run"],
    // Exactly one unexpired receipt.
    [(x) => { x.artifacts[QUIET] = 0; }, "backlog_ops_gate_quiet_artifact"],
    [(x) => { x.artifacts[QUIET] = 2; }, "backlog_ops_gate_quiet_artifact"],
  ];
  for (const [mutate, want] of cases) expect(await gate("marker-execute", mutate)).toBe(want);
  // marker-dry reads neither.
  const drySeen: string[] = [];
  expect((await backlogOpsGithubGate({ ...context, ...dispatchEnv("marker-dry") }, githubGet(githubFixture("marker-dry"), drySeen), true, { enabled: true })).stop).toBeNull();
  expect(drySeen.some((x) => x.includes(`/runs/${STOP}`) || x.includes(`/runs/${QUIET}`))).toBe(false);
});

/** A passing admission-quiet-dry receipt of QUIET on STOP over ORG1, its read3_end `end`, its stop_at the readback's. */
const quietReceipt = (o: { end: number; stopAt?: number; scope?: string; over?: Record<string, unknown>; summary?: Record<string, unknown>; refusal?: string | null }) => {
  const d = backlogOpsDispatch(dispatchEnv("admission-quiet-dry"), true);
  const summary = { ...quietSummary("pass"), stop_at: o.stopAt ?? STOP_AT, read3_start: o.end - 1000, read3_end: o.end, ...o.summary };
  const r = backlogOpsWithStopInForce(backlogOpsReceipt(d, QUIET, 0, JSON.stringify(summary), o.scope ?? MARKER_SCOPE()), o.refusal ?? null);
  return JSON.stringify({ ...r, ...o.over });
};

test("the credential step, a quiet that credited direct-path attempts: needs its attested deployment, a live read-back, and no drift; no caller passes one yet", () => {
  const now = STOP_AT + 3600_000, end = now - 120_000;
  const expect_ = { sha, run: QUIET, scope: MARKER_SCOPE(), scopeSize: 1, stopDeployRun: STOP, stopAtMs: STOP_AT };
  const digest = "e".repeat(32) + "f".repeat(32);
  const fence = { attested: true, deployment_id: "hosted_upload_admission", deployment_digest_a: "d" + "e".repeat(32), deployment_digest_b: "d" + "f".repeat(32), read_at_ms: now - 1, claimers: 3 };
  const base = quietSummary("pass");
  const zero = { inbox_direct_r1: 0, inbox_direct_r2: 0, inbox_direct_r3: 0 };
  const W = "observed_quiet_direct_waiting";
  const counted = (n: number) => ({ org_results: { org_1: { ...base.org_results.org_1, guarantee: n > 0 ? W : "observed_quiet", ...zero, inbox_direct_r1: n } },
    totals: { ...base.totals, ...zero, inbox_direct_r1: n } });
  const direct = (f: unknown = fence) => quietReceipt({ end, summary: { guarantee: "observed_quiet_direct_waiting", ...counted(1), ...(f === null ? {} : { direct_fence: f }) } });
  const live = { id: "hosted_upload_admission", digest };
  expect(checkMarkerQuietReceipt(direct(), expect_, now, live)).toBe(end);
  const code = (raw: string, dep: { id: string; digest: string } | null) => codeSync(() => checkMarkerQuietReceipt(raw, expect_, now, dep));
  // The default (every caller today): no read-back, so refused.
  expect(codeSync(() => checkMarkerQuietReceipt(direct(), expect_, now))).toBe("backlog_ops_bound_quiet_direct_no_readback");
  expect(code(direct(null), live)).toBe("backlog_ops_bound_quiet_direct_unattested");
  expect(code(direct({ ...fence, attested: false }), live)).toBe("backlog_ops_bound_quiet_direct_unattested");
  // attested is the JSON boolean true only (the runner's direct_fence_check matches): "True", "true" and 1 refuse. The
  // receipt writer refuses "True" itself (not a receipt code), so each is set in the receipt text as a reader would meet it.
  const withAttested = (v: unknown) => { const raw = direct(); expect(raw.split('"attested":true').length).toBe(2); return raw.replace('"attested":true', `"attested":${JSON.stringify(v)}`); };
  for (const attested of ["True", "true", 1]) expect(code(withAttested(attested), live)).toBe("backlog_ops_bound_quiet_direct_unattested");
  expect(code(withAttested(true), live)).toBeNull();
  expect(code(direct({ ...fence, deployment_digest_b: "x" }), live)).toBe("backlog_ops_bound_quiet_direct_unattested");
  // Deployment drift between quiet and the marker handoff: another digest or another deployment.
  expect(code(direct(), { ...live, digest: "e".repeat(64) })).toBe("backlog_ops_bound_quiet_direct_drift");
  expect(code(direct(), { ...live, id: "other_deployment" })).toBe("backlog_ops_bound_quiet_direct_drift");
  // Every other guarantee is untouched by the read-back.
  expect(checkMarkerQuietReceipt(quietReceipt({ end }), expect_, now)).toBe(end);
  // Malformed or downgraded receipts, with no read-back given: each its own closed code.
  const noRb = (summary: Record<string, unknown>) => codeSync(() => checkMarkerQuietReceipt(quietReceipt({ end, summary }), expect_, now));
  expect(noRb({ guarantee: undefined })).toBe("backlog_ops_bound_quiet_guarantee_missing");
  expect(noRb({ guarantee: 7 })).toBe("backlog_ops_bound_quiet_guarantee_missing");
  expect(noRb({ guarantee: "observed_quiet_everything" })).toBe("backlog_ops_bound_quiet_guarantee_unknown");
  for (const g of ["observed_quiet", "observed_quiet_settle", "observed_quiet_with_stale"]) {
    expect(noRb({ guarantee: g, ...counted(1) })).toBe("backlog_ops_bound_quiet_direct_downgraded");
    expect(noRb({ guarantee: g, org_results: { org_1: { ...base.org_results.org_1, inbox_direct_r3: 2 } } })).toBe("backlog_ops_bound_quiet_direct_downgraded");
    expect(noRb({ guarantee: g, totals: { ...base.totals, inbox_direct_r2: 1 } })).toBe("backlog_ops_bound_quiet_direct_downgraded");
    expect(noRb({ guarantee: g, ...counted(1), direct_fence: fence })).toBe("backlog_ops_bound_quiet_direct_downgraded");
  }
  expect(noRb({ guarantee: "observed_quiet_direct_waiting", ...counted(0), direct_fence: fence })).toBe("backlog_ops_bound_quiet_direct_empty");
  expect(noRb({ guarantee: "observed_quiet_direct_waiting", direct_fence: fence })).toBe("backlog_ops_bound_quiet_direct_empty");
  expect(noRb({ guarantee: "observed_quiet", ...counted(-1) })).toBe("backlog_ops_bound_quiet_direct_counts");
  expect(noRb({ guarantee: "observed_quiet", totals: { ...base.totals, inbox_direct_r1: 0.5 } })).toBe("backlog_ops_bound_quiet_direct_counts");
  expect(noRb({ guarantee: "observed_quiet", ...counted(0) })).toBeNull();
  // The per-round sums: with a matching live read-back, so the refusal is the sum check's own. org_1 credits r1=1 and
  // the total is missing, or says 0, or another round's per-org field is missing.
  const sums = (totals: Record<string, unknown>, org_1: Record<string, unknown> = { ...base.org_results.org_1, guarantee: W, ...zero, inbox_direct_r1: 1 }) =>
    code(quietReceipt({ end, summary: { guarantee: "observed_quiet_direct_waiting", direct_fence: fence, org_results: { org_1 }, totals } }), live);
  const { inbox_direct_r1: _r1, ...noR1 } = { ...base.totals, ...zero };
  expect(sums(noR1)).toBe("backlog_ops_bound_quiet_direct_total_missing");
  expect(sums({ ...base.totals, ...zero })).toBe("backlog_ops_bound_quiet_direct_sum");
  expect(sums({ ...base.totals, ...zero, inbox_direct_r1: 2 })).toBe("backlog_ops_bound_quiet_direct_sum");
  expect(sums({ ...base.totals, ...zero, inbox_direct_r1: 1 }, { ...base.org_results.org_1, guarantee: W, inbox_direct_r1: 1 })).toBe("backlog_ops_bound_quiet_direct_sum");
  expect(sums({ ...base.totals, ...zero, inbox_direct_r1: 1 })).toBeNull();
  // A legacy plain receipt with no direct field at all still passes.
  expect(noRb({ guarantee: "observed_quiet" })).toBeNull();
  // The rows of a counted receipt, each with a matching live read-back so the row checks are what refuse. row(g, n):
  // a row with its own guarantee and r1 = n.
  const row = (g: string, n = 0) => ({ ...base.org_results.org_1, guarantee: g, ...zero, inbox_direct_r1: n });
  const rowsCase = (summary: Record<string, unknown>, size = 1) =>
    codeSync(() => checkMarkerQuietReceipt(quietReceipt({ end, summary: { direct_fence: fence, ...summary } }), { ...expect_, scopeSize: size }, now, live));
  // The lander's counterexample, exactly: orgs=2, plain, three zero totals, only org_1 (zero, direct_waiting).
  const counter = { guarantee: "observed_quiet", orgs: 2, totals: { ...base.totals, ...zero }, org_results: { org_1: row(W) } };
  expect(rowsCase(counter, 2)).toBe("backlog_ops_bound_quiet_direct_rows");
  expect(codeSync(() => checkQuietGuarantee(counter))).toBe("backlog_ops_bound_quiet_direct_rows");
  // An extra row; an out-of-range row in place of org_1.
  expect(rowsCase({ guarantee: W, totals: { ...base.totals, ...zero, inbox_direct_r1: 1 }, org_results: { org_1: row(W, 1), org_2: row("observed_quiet") } }))
    .toBe("backlog_ops_bound_quiet_direct_rows");
  expect(rowsCase({ guarantee: W, totals: { ...base.totals, ...zero, inbox_direct_r1: 1 }, org_results: { org_2: row(W, 1) } })).toBe("backlog_ops_bound_quiet_direct_rows");
  // Every row present: a zero row that says direct_waiting under a plain run; a missing or unknown row guarantee; a
  // positive row that says plain under a direct_waiting run.
  const two = (a: unknown, b: unknown, g: string, r1: number) => rowsCase({ guarantee: g, orgs: 2, totals: { ...base.totals, ...zero, inbox_direct_r1: r1 }, org_results: { org_1: a, org_2: b } }, 2);
  expect(two(row("observed_quiet"), row(W), "observed_quiet", 0)).toBe("backlog_ops_bound_quiet_row_guarantee");
  expect(two(row(W, 1), { ...row("x"), guarantee: undefined }, W, 1)).toBe("backlog_ops_bound_quiet_row_guarantee");
  expect(two(row(W, 1), row("observed_quiet_everything"), W, 1)).toBe("backlog_ops_bound_quiet_row_guarantee");
  expect(two(row(W, 1), row("observed_quiet", 1), W, 2)).toBe("backlog_ops_bound_quiet_row_guarantee");
  // Rows consistent, the run's guarantee not their weakest (either way).
  expect(two(row("observed_quiet_settle"), row("observed_quiet"), "observed_quiet", 0)).toBe("backlog_ops_bound_quiet_row_combination");
  expect(two(row("observed_quiet"), row("observed_quiet"), "observed_quiet_with_stale", 0)).toBe("backlog_ops_bound_quiet_row_combination");
  // The consistent shapes pass: two rows, weakest wins.
  expect(two(row(W, 1), row("observed_quiet_with_stale"), W, 1)).toBeNull();
  expect(two(row("observed_quiet_settle"), row("observed_quiet"), "observed_quiet_settle", 0)).toBeNull();
});

test("the credential step, the bound quiet receipt: this sha and run, the run's scope, the same stop deploy still in force, verdict pass over the scope, stop_at the readback's, read3_end fresh", () => {
  const now = STOP_AT + 3600_000, end = now - 120_000;
  const expect_ = { sha, run: QUIET, scope: MARKER_SCOPE(), scopeSize: 1, stopDeployRun: STOP, stopAtMs: STOP_AT };
  const check = (raw: string, e = expect_, at = now) => codeSync(() => checkMarkerQuietReceipt(raw, e, at));
  expect(checkMarkerQuietReceipt(quietReceipt({ end }), expect_, now)).toBe(end);
  expect(BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS).toBe(600_000);
  const cases: Array<[string, string]> = [
    // Wrong scope (another scoped run's, or an unscoped one).
    [quietReceipt({ end, scope: backlogOpsScope({ BACKLOG_OPS_ORGS: ORG2 }).id }), "backlog_ops_bound_quiet_scope"],
    [quietReceipt({ end, scope: "all" }), "backlog_ops_bound_quiet_scope"],
    // Another stop deploy, the stop not in force after its reads, or a failed run.
    [quietReceipt({ end, over: { stop_deploy_run: "665" } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, over: { stop_deploy_run: undefined } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, refusal: "backlog_ops_stop_superseded" }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, over: { stop_in_force: undefined } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, over: { exitCode: 1 } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, over: { gate: undefined } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, over: { mode: "marker-dry" } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, over: { sha: "b".repeat(40) } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, over: { run: "778" } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, over: { contract: "backlog-ops-receipt/v0" } }), "backlog_ops_bound_quiet_receipt"],
    ["not json", "backlog_ops_bound_quiet_receipt"],
    ["[]", "backlog_ops_bound_quiet_receipt"],
    // Not a pass over exactly the scope.
    // (A fail verdict exits 1 in a real receipt; with the exit forced to 0 the verdict alone still refuses.)
    [quietReceipt({ end, summary: { verdict: "fail" } }), "backlog_ops_bound_quiet_receipt"],
    [quietReceipt({ end, summary: { verdict: "fail" }, over: { exitCode: 0 } }), "backlog_ops_bound_quiet_verdict"],
    [quietReceipt({ end, summary: { orgs: 2 } }), "backlog_ops_bound_quiet_verdict"],
    [quietReceipt({ end, summary: { gate: undefined } }), "backlog_ops_bound_quiet_verdict"],
    // stop_at is not the readback's createdOn.
    [quietReceipt({ end, stopAt: STOP_AT + 1 }), "backlog_ops_bound_quiet_stop_at"],
    [quietReceipt({ end, summary: { stop_at: undefined } }), "backlog_ops_bound_quiet_stop_at"],
    // Stale, in the future past the skew allowance, before the stop, or missing.
    [quietReceipt({ end: now - BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS - 1 }), "backlog_ops_bound_quiet_stale"],
    [quietReceipt({ end: now + BACKLOG_OPS_MARKER_QUIET_SKEW_MS + 1 }), "backlog_ops_bound_quiet_stale"],
    [quietReceipt({ end: STOP_AT }), "backlog_ops_bound_quiet_stale"],
    [quietReceipt({ end, summary: { read3_end: undefined } }), "backlog_ops_bound_quiet_stale"],
  ];
  for (const [raw, want] of cases) expect(check(raw)).toBe(want);
  // The boundaries are accepted.
  expect(check(quietReceipt({ end: now - BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS }))).toBeNull();
  expect(check(quietReceipt({ end: now + BACKLOG_OPS_MARKER_QUIET_SKEW_MS }))).toBeNull();
  // A scope of two needs orgs 2.
  expect(check(quietReceipt({ end, summary: { orgs: 2 } }), { ...expect_, scopeSize: 2 })).toBeNull();
  // From the downloaded file: missing refuses; every other mode reads nothing.
  const d = backlogOpsDispatch(dispatchEnv("marker-execute"), true);
  const env = { RUNNER_TEMP: "/tmp/rt", BACKLOG_OPS_ORGS: ORG1 };
  const stop = { stopAtMs: STOP_AT, ...LIVE };
  expect(codeSync(() => backlogOpsMarkerQuiet(env, d, stop, () => { throw new Error("missing"); }, now))).toBe("backlog_ops_bound_quiet_missing");
  expect(codeSync(() => backlogOpsMarkerQuiet(env, d, null, () => quietReceipt({ end }), now))).toBe("backlog_ops_bound_quiet_receipt");
  expect(backlogOpsMarkerQuiet(env, d, stop, (p) => { expect(p).toBe("/tmp/rt/backlog-ops-bound/quiet/backlog-ops-receipt.json"); return quietReceipt({ end }); }, now)!.expect)
    .toEqual(expect_);
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m !== "marker-execute"))
    expect(backlogOpsMarkerQuiet(env, backlogOpsDispatch(dispatchEnv(mode), true), stop, () => { throw new Error("unexpected"); }, now)).toBeNull();
});

test("live stop, the fence mirror: the plain-text INGEST_S3_FENCE_MIRROR value or null; only exactly \"on\" passes; admission-quiet-dry's read never refuses on it", async () => {
  const read = (extra: unknown[]) => readLiveStop(CF_TOKEN, cloudflare({ ...LIVE, stopped: ORG1, extra }).fetcher);
  expect((await read(MIRROR_ON)).fenceMirror).toBe("on");
  expect(codeSync(() => checkLiveMirror({ fenceMirror: "on" }))).toBeNull();
  for (const [extra, want] of [[[], null], [[{ name: "INGEST_S3_FENCE_MIRROR", type: "plain_text", text: "off" }], "off"],
    [[{ name: "INGEST_S3_FENCE_MIRROR", type: "secret_text" }], null], [[...MIRROR_ON, ...MIRROR_ON], null],
    [[{ name: "INGEST_S3_FENCE_MIRROR", type: "plain_text", text: "ON" }], "ON"]] as Array<[unknown[], string | null]>) {
    const live = await read(extra);
    expect(live.fenceMirror).toBe(want);
    expect(live.stoppedOrgs).toEqual([ORG1]);
    expect(codeSync(() => checkLiveMirror(live))).toBe("backlog_ops_stop_mirror");
  }
});

test("backlogOpsRun, marker-execute: the quiet receipt before any credential, the live stop and mirror and a fresh clock right before the write, and post-write drift bound into the receipt with reconcile_required", async () => {
  const xml = "<AssumeRoleWithWebIdentityResponse><Credentials><AccessKeyId>ASIAAAAAAAAAAAAAAAAA</AccessKeyId><SecretAccessKey>secret</SecretAccessKey>" +
    `<SessionToken>token</SessionToken><Expiration>${new Date(Date.now() + 6 * 3600_000).toISOString()}</Expiration></Credentials></AssumeRoleWithWebIdentityResponse>`;
  let stsCalls = 0;
  const fetcher = (async (url: string) => { stsCalls++; return url.startsWith("https://token.example/") ? new Response(JSON.stringify({ value: "a.b.c" })) : new Response(xml); }) as unknown as typeof fetch;
  const base = Date.now(), created = base - 2 * 3600_000, stopOn = created + 240_000;
  const url = `postgresql://${P.owner}.${P.project}:pw@${P.host}:${P.port}/${P.database}?sslmode=verify-full`;
  const scoped = MARKER_SCOPE();
  const put = (raw: string) => JSON.stringify({ ...JSON.parse(raw), scope: scoped });
  const written = { mode: "execute", sql: "unchanged", orgs: 1, orgs_ready: 0, orgs_present: 0, orgs_written: 1, orgs_refused: 0, stop: "absent" };
  const temps: string[] = [];
  type State = { deploymentId: string; versionId: string; stopped: string; extra: unknown[]; laterDeploy: boolean; laterConclusion: string };
  const run = async (o: { empty?: boolean; versionId?: string; stopped?: string; extra?: unknown[]; laterDeploy?: boolean; laterConclusion?: string; quiet?: string | null; token?: string;
    clock?: () => number; during?: (st: State) => void } = {}) => {
    const temp = mkdtempSync(join(tmpdir(), "backlog-ops-marker-")); temps.push(temp);
    const write = (kind: string, file: string, raw: string) => {
      mkdirSync(join(temp, "backlog-ops-bound", kind), { recursive: true });
      writeFileSync(join(temp, "backlog-ops-bound", kind, file), raw);
    };
    write("stop", "private-ingest-readback.json", JSON.stringify({ status: BACKLOG_OPS_STOP_READBACK_STATUS, ...LIVE,
      createdOn: new Date(stopOn).toISOString(), at: new Date(stopOn + 30_000).toISOString(), sourceCommit: STOP_SHA }));
    const q = o.quiet === undefined ? quietReceipt({ end: base - 120_000, stopAt: stopOn }) : o.quiet;
    if (q !== null) write("quiet", "backlog-ops-receipt.json", q);
    if (o.empty) {
      write("dry", "backlog-ops-receipt.json", put(receipt("marker-dry", DRY, { ...markerDryOk, sql: "empty" })));
    } else {
      write("dry", "backlog-ops-receipt.json", withPair(put(receipt("marker-dry", DRY, markerDryOk)), BACKFILL, FULL));
      write("backfill", "backlog-ops-receipt.json", put(receipt("backfill-catchup-execute", BACKFILL, { ...catchupOk, revisions: { failed: 0, rows: 4, slot_rows: 4000, merged: 4000 } })));
      write("full", "backlog-ops-receipt.json", put(receipt("backfill-execute", FULL, { ...fullOk, revisions: { failed: 0, rows: 0, slot_rows: 4000, merged: 4000 } })));
    }
    const state: State = { ...LIVE, versionId: o.versionId ?? LIVE.versionId, stopped: o.stopped ?? ORG1, extra: o.extra ?? MIRROR_ON, laterDeploy: o.laterDeploy ?? false, laterConclusion: o.laterConclusion ?? "success" };
    const cf = cloudflare(state as never);
    const github = async () => ({ total_count: 1, workflow_runs: state.laterDeploy
      ? [{ id: 901, display_title: `private-ingest deploy ${STOP_SHA}`, status: "completed", conclusion: state.laterConclusion, created_at: new Date().toISOString() }]
      : [{ id: Number(STOP), display_title: `private-ingest deploy ${STOP_SHA}`, status: "completed", conclusion: "success", created_at: new Date(created).toISOString() }] });
    const emptyConf = `MARKER-EXECUTE ${sha} DRY ${DRY} EMPTY-LEDGER STOP ${STOP} QUIET ${QUIET} ATTEST ${scoped} ${ATTEST}`;
    const env: Record<string, string> = { ...target, ...REARM_ENV,
      ...dispatchEnv("marker-execute", o.empty ? { BACKLOG_OPS_BACKFILL_RUN: "", BACKLOG_OPS_FULL_BACKFILL_RUN: "", BACKLOG_OPS_CONFIRMATION: emptyConf } : {}),
      ...(o.empty ? {} : { BACKLOG_OPS_REVISIONS_SINCE_MS: String(SINCE), BACKLOG_OPS_CATCHUP_CREATED_MS: String(CREATED) }),
      BACKLOG_OPS_ORGS: ORG1, BACKLOG_OPS_STOP_RUN_CREATED_MS: String(created), BACKLOG_OPS_STOP_RUN_UPDATED_MS: String(created + 600_000), BACKLOG_OPS_STOP_RUN_SHA: STOP_SHA,
      BACKLOG_OPS_CLOUDFLARE_READ_TOKEN: o.token ?? CF_TOKEN, GITHUB_TOKEN: "ghs_fixture", SUPABASE_MIGRATION_OWNER_URL: url,
      GITHUB_SHA: sha, GITHUB_RUN_ID: "77", RUNNER_TEMP: temp, PATH: "/usr/bin",
      ACTIONS_ID_TOKEN_REQUEST_URL: "https://token.example/x", ACTIONS_ID_TOKEN_REQUEST_TOKEN: "req" };
    let spawned: ChildSpec | null = null;
    stsCalls = 0;
    const result = await backlogOpsRun(env, { fetcher, cloudflare: cf.fetcher, github, now: o.clock, runChild: async (c) => {
      spawned = c;
      o.during?.(state);
      return { code: 0, stdout: JSON.stringify(written) + "\n" };
    } }).then((c) => ({ c }), (e) => ({ refused: (e as { code?: string }).code }));
    let saved: Record<string, any> | null = null;
    try { saved = JSON.parse(readFileSync(join(temp, "backlog-ops-out", "backlog-ops-receipt.json"), "utf8")); } catch { /* none */ }
    return { result, saved, spawned: spawned as ChildSpec | null, cfCalls: cf.calls.length, sts: stsCalls };
  };
  const savedLog = console.log;
  console.log = () => {};
  try {
    // Both variants: green, the stop and mirror read twice (before and after the write), the quiet run recorded.
    for (const empty of [false, true]) {
      const ok = await run({ empty });
      expect([ok.result, ok.saved!.exitCode, ok.saved!.stop_in_force, ok.saved!.stop_deploy_run, ok.saved!.quiet_run]).toEqual([{ c: 0 }, 0, true, STOP, QUIET]);
      expect("reconcile_required" in ok.saved!).toBe(false);
      expect(ok.saved!.summary).toEqual(written);
      expect(ok.cfCalls).toBe(4);
      expect(ok.spawned!.args[0]).toEndWith("scripts/fence-authority-marker.ts");
      expect(ok.spawned!.args).toContain(empty ? "--empty-ledger" : "--catchup-created-ms");
      // Neither token reaches the tool, and stop_at is no argv of the marker's.
      expect(JSON.stringify(ok.spawned)).not.toContain(CF_TOKEN);
      expect(JSON.stringify(ok.spawned)).not.toContain("ghs_fixture");
      expect(ok.spawned!.args).not.toContain("--stop-at-ms");
    }
    // Refused before any credential (no STS call, no tool): the quiet receipt missing, stale, on another stop, or the token unset.
    for (const [o, want] of [[{ quiet: null }, "backlog_ops_bound_quiet_missing"],
      [{ quiet: quietReceipt({ end: base - BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS - 60_000, stopAt: stopOn }) }, "backlog_ops_bound_quiet_stale"],
      [{ quiet: quietReceipt({ end: base - 120_000, stopAt: stopOn, over: { stop_deploy_run: "665" } }) }, "backlog_ops_bound_quiet_receipt"],
      [{ quiet: quietReceipt({ end: base - 120_000, stopAt: stopOn, refusal: "backlog_ops_stop_later_deploy" }) }, "backlog_ops_bound_quiet_receipt"],
      [{ quiet: quietReceipt({ end: base - 120_000, stopAt: stopOn - 1 }) }, "backlog_ops_bound_quiet_stop_at"],
      [{ quiet: quietReceipt({ end: base - 120_000, stopAt: stopOn, scope: backlogOpsScope({ BACKLOG_OPS_ORGS: ORG2 }).id }) }, "backlog_ops_bound_quiet_scope"],
      [{ token: "" }, "backlog_ops_stop_live_token"]] as Array<[Parameters<typeof run>[0], string]>) {
      const r = await run(o);
      expect([r.result, r.spawned, r.saved, r.sts]).toEqual([{ refused: want }, null, null, 0]);
    }
    // Refused right before the write (after the role session): the live stop or the mirror is not what was attested.
    for (const [o, want] of [[{ stopped: ORG2 }, "backlog_ops_stop_scope"], [{ extra: [] }, "backlog_ops_stop_mirror"],
      [{ extra: [{ name: "INGEST_S3_FENCE_MIRROR", type: "plain_text", text: "off" }] }, "backlog_ops_stop_mirror"],
      [{ laterDeploy: true }, "backlog_ops_stop_later_deploy"],
      // The live Worker still reads as the readback's, but a later deploy attempt exists that ended failed or
      // cancelled: it may have changed the Worker in between, so marker-execute refuses before the write.
      [{ laterDeploy: true, laterConclusion: "failure" }, "backlog_ops_stop_later_deploy"],
      [{ laterDeploy: true, laterConclusion: "cancelled" }, "backlog_ops_stop_later_deploy"]] as Array<[Parameters<typeof run>[0], string]>) {
      for (const empty of [false, true]) {
        const r = await run({ ...o, empty });
        expect([r.result, r.spawned, r.saved]).toEqual([{ refused: want }, null, null]);
      }
    }
    // A superseded deployment (the live version is no longer the readback's) before the write.
    const superseded = await run({ versionId: "00000000-0000-4000-8000-00000000d0ff" });
    expect([superseded.result, superseded.spawned, superseded.saved]).toEqual([{ refused: "backlog_ops_stop_superseded" }, null, null]);
    // Fresh at entry, stale by the spawn: the clock advances past the limit between the entry check and the spawn.
    let reads = 0;
    const advancing = () => (reads++ === 0 ? base : base - 120_000 + BACKLOG_OPS_MARKER_QUIET_MAX_AGE_MS + 1);
    const late = await run({ clock: advancing });
    expect([late.result, late.spawned, late.saved, reads]).toEqual([{ refused: "backlog_ops_bound_quiet_stale" }, null, null, 2]);
    // After the write: drift is bound into the receipt; the tool's counts are kept and reconciliation required.
    for (const [during, want] of [[(st: State) => { st.versionId = "00000000-0000-4000-8000-00000000d0ff"; }, "backlog_ops_stop_superseded"],
      [(st: State) => { st.extra = []; }, "backlog_ops_stop_mirror"], [(st: State) => { st.stopped = ORG2; }, "backlog_ops_stop_scope"],
      [(st: State) => { st.laterDeploy = true; }, "backlog_ops_stop_later_deploy"]] as Array<[(st: State) => void, string]>) {
      const r = await run({ during });
      expect(r.spawned).not.toBeNull();
      expect([r.result, r.saved!.exitCode, r.saved!.stop_in_force, r.saved!.stop_refused, r.saved!.reconcile_required]).toEqual([{ c: 1 }, 1, false, want, true]);
      expect(r.saved!.summary).toEqual(written);
    }
  } finally {
    console.log = savedLog;
    for (const t of temps) rmSync(t, { recursive: true, force: true });
  }
});

test("receipts: marker-execute records its stop deploy and quiet run; reconcile_required only on a marker-execute post-write refusal; other modes unchanged", () => {
  const x = backlogOpsDispatch(dispatchEnv("marker-execute"), true);
  const r = backlogOpsReceipt(x, "9", 0, JSON.stringify({ mode: "execute", orgs_written: 1 }));
  expect([r.stop_deploy_run, r.quiet_run, "gate" in r]).toEqual([STOP, QUIET, false]);
  expect(backlogOpsWithStopInForce(r, null)).toEqual({ ...r, stop_in_force: true });
  expect(backlogOpsWithStopInForce(r, "backlog_ops_stop_mirror")).toEqual({ ...r, stop_in_force: false, stop_refused: "backlog_ops_stop_mirror", reconcile_required: true, exitCode: 1 });
  // admission-quiet-dry: as before, never reconcile_required.
  const q = backlogOpsReceipt(backlogOpsDispatch(dispatchEnv("admission-quiet-dry"), true), "9", 0, JSON.stringify(quietSummary("pass")));
  expect("reconcile_required" in backlogOpsWithStopInForce(q, "backlog_ops_stop_superseded")).toBe(false);
  expect("quiet_run" in q).toBe(false);
  for (const mode of BACKLOG_OPS_MODES.filter((m) => m !== "marker-execute" && m !== "admission-quiet-dry")) {
    const other = backlogOpsReceipt(backlogOpsDispatch(dispatchEnv(mode), true), "9", 0, "{}");
    expect("stop_deploy_run" in other || "quiet_run" in other).toBe(false);
    expect(codeSync(() => backlogOpsWithStopInForce(other, null))).toBe("backlog_ops_stop_unexpected");
  }
});

test("workflow: marker-execute's quiet_run input, the readback and quiet receipt downloads, and the stop-check tokens for that mode", () => {
  const yml = readFileSync(fileURLToPath(new URL("../../../" + BACKLOG_OPS_WORKFLOW, import.meta.url)), "utf8");
  expect(yml).toMatch(/\n      quiet_run:\n        description: [^\n]+\n        type: string\n        default: ""\n/u);
  expect(yml.match(/BACKLOG_OPS_QUIET_RUN: \$\{\{ inputs\.quiet_run \}\}/gu)?.length).toBe(1);
  const dl = yml.indexOf("      - name: Download the bound quiet observation's receipt (marker-execute)");
  expect(dl).toBeGreaterThan(yml.indexOf("id: recheck"));
  expect(dl).toBeLessThan(yml.indexOf("run: bun scripts/backlog-ops.ts"));
  expect(yml.slice(dl, dl + 500)).toContain([
    "        if: inputs.mode == 'marker-execute'",
    "        uses: actions/download-artifact@v4",
    "        with:",
    `          name: ${BACKLOG_OPS_RECEIPT_ARTIFACT}`,
    "          path: ${{ runner.temp }}/backlog-ops-bound/quiet",
    "          repository: ${{ github.repository }}",
    "          run-id: ${{ inputs.quiet_run }}",
  ].join("\n"));
  // The confirmation's documented form names STOP and QUIET before ATTEST.
  expect(yml).toContain("STOP <stop_deploy_run> QUIET <quiet_run> ATTEST <scope id from the marker-dry receipt>");
});
