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
});

describe("overlap alert credentials from the pipeline secret", () => {
  test("only string fields are carried; anything else leaves the env as it was", () => {
    const base = { A: "1" };
    expect(secretEnv(undefined, base)).toBe(base);
    expect(secretEnv([1], base)).toBe(base);
    expect(secretEnv({ relaycast_token: "t", github_app_key: "k", other: "x" }, base)).toEqual({ A: "1", OVERLAP_ALERTS_RELAYCAST_TOKEN: "t", OVERLAP_ALERTS_GITHUB_APP_KEY: "k" });
    expect(secretEnv({ relaycast_token: 5 }, base)).toEqual({ A: "1" });
  });
});
