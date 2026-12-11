import { describe, expect, test } from "bun:test";
import { overlapAlertsEnv, overlapAlertsSetting } from "../session-pipeline.ts";
import { overlapAlertsEnv as secretEnv } from "../../../src/session-pipeline/lambda.ts";

const refuse = (m: string): never => { throw new Error(m); };
const ok = { workspaces: ["ws-1"], pollWorkspace: "ws-1", repos: ["o/r"], recipient: "person", relaycastApi: "https://relay.example", githubAppId: "1", githubInstallationId: "2" };

describe("overlapAlerts stack setting", () => {
  test("absent renders nothing; present renders the OVERLAP_ALERTS_* switches and no credential", () => {
    expect(overlapAlertsEnv(undefined)).toEqual({});
    const env = overlapAlertsEnv(overlapAlertsSetting(ok, refuse));
    expect(env).toEqual({ OVERLAP_ALERTS_WORKSPACES: "ws-1", OVERLAP_ALERTS_POLL_WORKSPACE: "ws-1", OVERLAP_ALERTS_REPOS: "o/r", OVERLAP_ALERTS_RECIPIENT: "person",
      OVERLAP_ALERTS_RELAYCAST_API: "https://relay.example", OVERLAP_ALERTS_GITHUB_APP_ID: "1", OVERLAP_ALERTS_GITHUB_INSTALLATION_ID: "2" });
    expect(Object.keys(env).some((k) => /TOKEN|KEY$/u.test(k))).toBe(false);
  });
  test("refuses anything malformed or unknown", () => {
    for (const bad of [null, [], { ...ok, extra: 1 }, { ...ok, workspaces: [] }, { ...ok, pollWorkspace: "ws-2" }, { ...ok, repos: ["o/r;x"] },
      { ...ok, relaycastApi: "http://relay.example" }, { ...ok, githubAppId: 1 }, { ...ok, recipient: "a b" }, { ...ok, model: "x y" }])
      expect(() => overlapAlertsSetting(bad, refuse)).toThrow("overlapAlerts");
  });
  test("a Nango connection instead of an app renders only the connection, and never both", () => {
    const { githubAppId: _a, githubInstallationId: _b, ...noApp } = ok;
    expect(overlapAlertsEnv(overlapAlertsSetting({ ...noApp, nangoConnectionId: "conn-1" }, refuse))).toMatchObject({ OVERLAP_ALERTS_NANGO_CONNECTION_ID: "conn-1" });
    expect(Object.keys(overlapAlertsEnv(overlapAlertsSetting({ ...noApp, nangoConnectionId: "conn-1" }, refuse))).some((k) => k.startsWith("OVERLAP_ALERTS_GITHUB_"))).toBe(false);
    for (const bad of [{ ...ok, nangoConnectionId: "conn-1" }, { ...noApp, nangoConnectionId: "a/b" }, { ...ok, nangoProviderConfigKey: "github-relay" }])
      expect(() => overlapAlertsSetting(bad, refuse)).toThrow("overlapAlerts");
  });
});

describe("overlap alert credentials from the pipeline secret", () => {
  test("only string fields are carried; anything else leaves the env as it was", () => {
    const base = { A: "1" };
    expect(secretEnv(undefined, base)).toBe(base);
    expect(secretEnv([1], base)).toBe(base);
    expect(secretEnv({ relaycast_token: "t", github_app_key: "k", other: "x" }, base)).toEqual({ A: "1", OVERLAP_ALERTS_RELAYCAST_TOKEN: "t", OVERLAP_ALERTS_GITHUB_APP_KEY: "k" });
    expect(secretEnv({ nango_secret_key: "n" }, base)).toEqual({ A: "1", OVERLAP_ALERTS_NANGO_SECRET_KEY: "n" });
    expect(secretEnv({ relaycast_token: 5 }, base)).toEqual({ A: "1" });
  });
});

describe("overlap alerts object root grants", () => {
  test("bucket and key grants name only overlap-alerts/v1/*, and only when the setting is present", async () => {
    const { pipelineBucketStatements, OVERLAP_ALERTS_OBJECT_GLOB } = await import("../session-pipeline.ts");
    const { transcriptKeyPolicy } = await import("../transcript-store.ts");
    const { RECORD_PREFIX: CLAIM_PREFIX, FILES_PREFIX } = await import("../../../src/session-intel/pr-overlap/claim.ts");
    const root = OVERLAP_ALERTS_OBJECT_GLOB.replace("*", "");
    expect(CLAIM_PREFIX.startsWith(root) && FILES_PREFIX.startsWith(root)).toBe(true);
    const base = { bucketArn: "arn:aws:s3:::b", roleArn: "arn:aws:iam::1:role/p" };
    expect(JSON.stringify(pipelineBucketStatements(base))).not.toContain("overlap-alerts");
    const on = pipelineBucketStatements({ ...base, overlapAlerts: true }).find((s) => s.Sid === "SessionPipelineOverlapAlertsObjects")!;
    expect(on.Action).toEqual(["s3:GetObject", "s3:PutObject"]);
    expect(on.Resource).toEqual(["arn:aws:s3:::b/overlap-alerts/v1/*"]);
    const k = { accountId: "1", region: "us-east-1", bucketName: "b", writerArn: "w", srvWriterArn: "s", readerArn: "r", pipelineRoleArn: "arn:aws:iam::1:role/p" };
    expect(JSON.stringify(transcriptKeyPolicy(k))).not.toContain("overlap-alerts");
    const grant = transcriptKeyPolicy({ ...k, overlapAlerts: true }).Statement.find((s) => s.Sid === "SessionPipelineOverlapAlertsKeysViaS3") as { Condition: { StringLike: Record<string, string> } };
    expect(grant.Condition.StringLike["kms:EncryptionContext:aws:s3:arn"]).toBe("arn:aws:s3:::b/overlap-alerts/v1/*");
  });
});

describe("overlap alerts schedule", () => {
  test("its own minute rule targets {overlapAlerts:true}, enabled only with the setting, declared only with schedules.overlapAlerts", async () => {
    const { overlapAlertsScheduleProps, sessionPipelineNames, sessionPipelinePermissions, declaredScheduleResources, assertSessionPipelineInputs } = await import("../session-pipeline.ts");
    const names = sessionPipelineNames("s", "111122223333", "us-east-1");
    const off = overlapAlertsScheduleProps({ names, functionArn: "arn:fn", p: {} as never, tags: {} });
    expect(off).toMatchObject({ name: "96bulls-s-session-overlap-alerts", scheduleExpression: "rate(1 minute)", state: "DISABLED", targets: [{ Input: JSON.stringify({ overlapAlerts: true }) }] });
    expect(overlapAlertsScheduleProps({ names, functionArn: "arn:fn", p: { overlapAlerts: ok } as never, tags: {} }).state).toBe("ENABLED");
    expect(declaredScheduleResources({} as never)).not.toContain("session-overlap-alerts-schedule");
    expect(declaredScheduleResources({ schedules: { overlapAlerts: true } } as never)).toEqual(["session-overlap-alerts-schedule", "session-overlap-alerts-permission"]);
    const perms = sessionPipelinePermissions({ accountId: "111122223333", functionName: "f", ruleArn: "r", briefRuleArn: "b", overlapAlertsRuleArn: "arn:rule/overlap", roleArn: "role" });
    expect(perms.find((g) => g.id === "session-overlap-alerts-permission")!.props).toMatchObject({ sourceArn: "arn:rule/overlap", principal: "events.amazonaws.com" });
    expect(() => assertSessionPipelineInputs({ overlapAlerts: ok }, refuse)).toThrow("schedules.overlapAlerts");
  });
});
