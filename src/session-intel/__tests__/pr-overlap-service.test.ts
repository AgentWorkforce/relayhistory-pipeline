import { describe, expect, test } from "bun:test";
import { assertMissingKeyReadable, overlapAlertsService, overlapServiceAlerts, overlapServiceConfig, overlapServiceEnabled, OverlapServiceRefused, tickHealth } from "../pr-overlap/service.ts";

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
    expect(typeof overlapServiceAlerts(base, cfg, { store }).alerts.forTick).toBe("function");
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

  test("tick health: any failure fails the tick; a read with no failure is good; a throttled skip is neither", () => {
    expect(tickHealth({ overlap_poll_read: 2, overlap_alone: 3 })).toBe("good");
    expect(tickHealth({ overlap_poll_read: 1, "overlap_rate-limited": 1 })).toBe("good");
    expect(tickHealth({ overlap_poll_read: 1, overlap_poll_failed: 1 })).toBe("failed");
    expect(tickHealth({ overlap_poll_failed: 1 })).toBe("failed");
    expect(tickHealth({ "overlap_out-of-time": 1 })).toBe("failed");
    expect(tickHealth({ overlap_poll_read: 1, "overlap_judge-failed": 1 })).toBe("failed");
    expect(tickHealth({ overlap_poll_read: 1, "overlap_notify-failed": 1 })).toBe("failed");
    expect(tickHealth({ overlap_poll_skipped: 1 })).toBe("skipped");
    expect(tickHealth({})).toBe("skipped");
  });

  test("probes: a sustained poll outage turns /healthz 503 and keeps /readyz 503; one good tick recovers both", async () => {
    const stop = new AbortController();
    let port = 0;
    const script: Record<string, number>[] = [
      ...Array.from({ length: 5 }, () => ({ overlap_poll_failed: 1 })),
      { overlap_poll_skipped: 1 },
    ];
    let step = 0, gate: (() => void) | null = null;
    const sleep = (_ms: number, signal: AbortSignal) => new Promise<void>((resolve) => { gate = resolve; signal.addEventListener("abort", () => resolve(), { once: true }); });
    let next: Record<string, number> | null = null;
    const run = overlapAlertsService({ OVERLAP_ALERTS_ENABLED: "true", ...base }, {
      signal: stop.signal, host: "127.0.0.1", port: 0, onListening: (p) => { port = p; },
      ports: { store: () => ({}) as never }, sleep,
      tick: async () => next ?? script[Math.min(step++, script.length - 1)]!,
    });
    const probe = async (path: string) => { const r = await fetch(`http://127.0.0.1:${port}${path}`); return { status: r.status, body: await r.json() as Record<string, unknown> }; };
    const advance = async () => { while (!gate) await Bun.sleep(2); const g = gate; gate = null; g(); };
    while (!port) await Bun.sleep(2);
    for (let i = 0; i < 5; i++) await advance();
    while (!gate) await Bun.sleep(2);
    expect(await probe("/healthz")).toEqual({ status: 503, body: { ok: false, enabled: true, reason: "tick_failing" } });
    expect((await probe("/readyz")).status).toBe(503);
    await advance(); // a throttled skip neither clears nor extends the streak
    while (!gate) await Bun.sleep(2);
    expect((await probe("/healthz")).status).toBe(503);
    next = { overlap_poll_read: 1 };
    await advance();
    while (!gate) await Bun.sleep(2);
    expect(await probe("/healthz")).toEqual({ status: 200, body: { ok: true, enabled: true, reason: "ok" } });
    expect((await probe("/readyz")).status).toBe(200);
    stop.abort();
    expect(await run).toEqual({ enabled: true, ticks: 1 });
  });

  test("the real poll against a failing GitHub is a failed tick, never ready", async () => {
    const stop = new AbortController();
    let port = 0, slept = 0;
    const fetchStub = (async () => new Response("{}", { status: 500 })) as unknown as typeof fetch;
    const run = overlapAlertsService({ OVERLAP_ALERTS_ENABLED: "true", ...base }, {
      signal: stop.signal, host: "127.0.0.1", port: 0, onListening: (p) => { port = p; },
      ports: { store: () => ({}) as never, fetch: fetchStub },
      sleep: async (_ms, signal) => { slept++; await new Promise<void>((r) => signal.addEventListener("abort", () => r(), { once: true })); },
    });
    while (!port || !slept) await Bun.sleep(5);
    expect((await fetch(`http://127.0.0.1:${port}/readyz`)).status).toBe(503);
    stop.abort();
    expect(await run).toEqual({ enabled: true, ticks: 0 });
  });

  test("startup: an absent record that reads as denied (no s3:ListBucket) refuses; not_found passes; transient is left to the loop", async () => {
    const { errorForStatus } = await import("../../../packages/object-store/src/errors.ts");
    const storeAnswering = (status: number) => ({ get: async () => { throw errorForStatus("s3", "k", status, ""); } }) as never;
    await expect(assertMissingKeyReadable(storeAnswering(404))).resolves.toBeUndefined();
    await expect(assertMissingKeyReadable(storeAnswering(503))).resolves.toBeUndefined();
    let refused: unknown;
    try { await assertMissingKeyReadable(storeAnswering(403)); } catch (e) { refused = e; }
    expect(refused).toBeInstanceOf(OverlapServiceRefused);
    expect((refused as OverlapServiceRefused).code).toBe("s3_missing_key_denied");
    await expect(overlapAlertsService({ OVERLAP_ALERTS_ENABLED: "true", ...base }, { port: 0, ports: { store: () => storeAnswering(403) } })).rejects.toBeInstanceOf(OverlapServiceRefused);
  });

  test("records: S3 404 reads as absent; 403 stays a failure, so nothing is judged or sent without a record", async () => {
    const { errorForStatus } = await import("../../../packages/object-store/src/errors.ts");
    const { objectStoreRecords } = await import("../pr-overlap/claim.ts");
    const answering = (status: number) => objectStoreRecords({ get: async () => { throw errorForStatus("s3", "k", status, ""); } } as never);
    expect(await answering(404).read("o/r#1/delivered")).toBeNull();
    await expect(answering(403).read("o/r#1/delivered")).rejects.toMatchObject({ code: "unauthorized" });
  });
});
