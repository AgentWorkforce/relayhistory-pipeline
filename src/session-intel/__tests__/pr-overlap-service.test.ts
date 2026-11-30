import { describe, expect, test } from "bun:test";
import { overlapAlertsService, overlapServiceAlerts, overlapServiceConfig, overlapServiceEnabled, OverlapServiceRefused } from "../pr-overlap/service.ts";

const base = {
  OVERLAP_ALERTS_WORKSPACES: "w1", OVERLAP_ALERTS_POLL_WORKSPACE: "w1", OVERLAP_ALERTS_REPOS: "o/r", OVERLAP_ALERTS_RECIPIENT: "k",
  OVERLAP_ALERTS_RELAYCAST_API: "https://relay.example", OVERLAP_ALERTS_RELAYCAST_TOKEN: "sekrit-token",
  OVERLAP_ALERTS_GITHUB_APP_ID: "1", OVERLAP_ALERTS_GITHUB_INSTALLATION_ID: "2", OVERLAP_ALERTS_GITHUB_APP_KEY: "sekrit-key",
  OVERLAP_ALERTS_S3_BUCKET: "pipeline-bucket", OVERLAP_ALERTS_S3_REGION: "us-west-2",
  OVERLAP_ALERTS_OPENAI_API_KEY: "sk-sekrit", AWS_CONTAINER_CREDENTIALS_FULL_URI: "http://169.254.170.23/v1/credentials",
};
const code = (f: () => unknown) => { try { f(); return "ok"; } catch (e) { expect(e).toBeInstanceOf(OverlapServiceRefused); expect((e as Error).message).not.toContain("sekrit"); return (e as OverlapServiceRefused).code; } };

describe("overlap alerts EKS service", () => {
  test("flag: exactly true runs; unset, empty or false is dormant; anything else refuses", () => {
    expect(overlapServiceEnabled({})).toBe(false);
    expect(overlapServiceEnabled({ OVERLAP_ALERTS_ENABLED: "" })).toBe(false);
    expect(overlapServiceEnabled({ OVERLAP_ALERTS_ENABLED: "false" })).toBe(false);
    expect(overlapServiceEnabled({ OVERLAP_ALERTS_ENABLED: "true" })).toBe(true);
    expect(code(() => overlapServiceEnabled({ OVERLAP_ALERTS_ENABLED: "TRUE" }))).toBe("flag_invalid");
  });

  test("config: bucket and region required; tick bounded", () => {
    expect(overlapServiceConfig(base)).toEqual({ tickMs: 60_000, bucket: "pipeline-bucket", region: "us-west-2" });
    expect(code(() => overlapServiceConfig({ ...base, OVERLAP_ALERTS_S3_BUCKET: "" }))).toBe("s3_bucket_missing");
    expect(code(() => overlapServiceConfig({ ...base, OVERLAP_ALERTS_S3_REGION: undefined }))).toBe("s3_region_missing");
    expect(code(() => overlapServiceConfig({ ...base, OVERLAP_ALERTS_S3_REGION: "west" }))).toBe("s3_region_invalid");
    expect(code(() => overlapServiceConfig({ ...base, OVERLAP_ALERTS_TICK_MS: "1000" }))).toBe("tick_ms_invalid");
    expect(code(() => overlapServiceConfig({ ...base, OVERLAP_ALERTS_TICK_MS: "060000" }))).toBe("tick_ms_invalid");
    expect(overlapServiceConfig({ ...base, OVERLAP_ALERTS_TICK_MS: "120000" }).tickMs).toBe(120_000);
  });

  test("alerts: pod identity, model key and the overlap settings are all required; secrets never in the code", () => {
    const cfg = overlapServiceConfig(base);
    const store = () => ({}) as never;
    expect(typeof overlapServiceAlerts(base, cfg, { store }).forTick).toBe("function");
    expect(code(() => overlapServiceAlerts({ ...base, AWS_CONTAINER_CREDENTIALS_FULL_URI: undefined }, cfg, { store }))).toBe("credentials_missing");
    expect(code(() => overlapServiceAlerts({ ...base, AWS_CONTAINER_CREDENTIALS_FULL_URI: "http://evil.example/creds" }, cfg, { store }))).toBe("credentials_endpoint_untrusted");
    expect(code(() => overlapServiceAlerts({ ...base, OVERLAP_ALERTS_OPENAI_API_KEY: undefined }, cfg, { store }))).toBe("openai_api_key_missing");
    expect(code(() => overlapServiceAlerts({ ...base, OVERLAP_ALERTS_OPENAI_API_KEY: "sk-x-disabled" }, cfg, { store }))).toBe("openai_api_key_missing");
    expect(code(() => overlapServiceAlerts({ ...base, OVERLAP_ALERTS_WORKSPACES: "" }, cfg, { store }))).toBe("overlap_alerts_workspaces_missing");
    expect(code(() => overlapServiceAlerts({ ...base, OVERLAP_ALERTS_RECIPIENT: "" }, cfg, { store }))).toBe("overlap_alerts_recipient_missing");
  });

  test("dormant: serves probes enabled:false, reads no other setting, stops on abort", async () => {
    const stop = new AbortController();
    let port = 0;
    const run = overlapAlertsService({ WORKER_HEALTH_PORT: "8081" }, { signal: stop.signal, host: "127.0.0.1", port: 0, onListening: (p) => { port = p; } });
    while (!port) await Bun.sleep(5);
    const health = await fetch(`http://127.0.0.1:${port}/healthz`);
    expect(health.status).toBe(200);
    expect(await health.json()).toEqual({ ok: true, enabled: false });
    stop.abort();
    expect(await run).toEqual({ enabled: false, ticks: 0 });
  });

  test("enabled with a refused setting rejects before listening (exit 2)", async () => {
    await expect(overlapAlertsService({ OVERLAP_ALERTS_ENABLED: "true", ...base, OVERLAP_ALERTS_S3_BUCKET: "" }, { port: 0 })).rejects.toBeInstanceOf(OverlapServiceRefused);
  });

  test("enabled: ticks the poll and reports ready", async () => {
    const stop = new AbortController();
    let port = 0;
    // GitHub answers 500 for everything: the poll counts the failure and the tick still completes.
    const fetchStub = (async () => new Response("{}", { status: 500 })) as unknown as typeof fetch;
    const run = overlapAlertsService({ OVERLAP_ALERTS_ENABLED: "true", ...base }, {
      signal: stop.signal, host: "127.0.0.1", port: 0, onListening: (p) => { port = p; },
      ports: { store: () => ({}) as never, fetch: fetchStub },
    });
    while (!port) await Bun.sleep(5);
    let ready = 503;
    for (let i = 0; i < 200 && ready !== 200; i++) { ready = (await fetch(`http://127.0.0.1:${port}/readyz`)).status; if (ready !== 200) await Bun.sleep(10); }
    expect(ready).toBe(200);
    stop.abort();
    const out = await run;
    expect(out.enabled).toBe(true);
    expect(out.ticks).toBeGreaterThanOrEqual(1);
  });
});
