/**
 * SESSION_ERASE_STAGES (flags.ts, selfhost-config.ts): the operator erase on async admission, direct upload and the
 * S3 ledger, through the inbox lifecycle rule (inbox-lifecycle.ts). Default "global" keeps every earlier refusal.
 */
import { describe, expect, test } from "bun:test";
import { eraseRuntimeSettings, eraseStagesMode } from "../flags.ts";

const SECRET = "s".repeat(40);
const fence = { SESSION_ERASE_FENCE_ENFORCED: "1" };

describe("SESSION_ERASE_STAGES (flags.ts)", () => {
  test("global by default; exactly scoped; anything else refuses startup", () => {
    for (const v of [undefined, "", "global"]) expect(eraseStagesMode(v)).toBe("global");
    expect(eraseStagesMode("scoped")).toBe("scoped");
    for (const v of ["Scoped", " scoped", "on", "1", "true"]) expect(() => eraseStagesMode(v)).toThrow(/SESSION_ERASE_STAGES must be global or scoped/);
  });

  test("global: settings and refusals exactly as before", () => {
    expect(eraseRuntimeSettings({}, { enabled: false })).toEqual({});
    expect(eraseRuntimeSettings({ SESSION_ERASE_STAGES: "global", ...fence }, { enabled: true })).toEqual({ eraseFenceEnforced: true });
    expect(() => eraseRuntimeSettings(fence, { enabled: true }, {})).toThrow(/synchronous/);
    expect(() => eraseRuntimeSettings({ ...fence, HISTORY_UPLOAD_DIRECT: "on" }, { enabled: true })).toThrow(/desktop uploads/);
  });

  test("scoped: lifts only the async-admission and direct-upload refusals", () => {
    const scoped = { ...fence, SESSION_ERASE_STAGES: "scoped", SESSION_ERASE_BYTES_ENABLED: "1", SESSION_ERASE_WORKER_TRANSITION: "1" };
    expect(eraseRuntimeSettings(scoped, { enabled: true }, {})).toEqual({ eraseFenceEnforced: true, eraseBytesEnabled: true, eraseStagesScoped: true });
    expect(eraseRuntimeSettings({ ...scoped, HISTORY_UPLOAD_DIRECT: "on" }, { enabled: true }, {})).toMatchObject({ eraseStagesScoped: true });
    // Bytes need the worker transition: only its re-verify sweeps remove copies processed after a pass.
    const { SESSION_ERASE_WORKER_TRANSITION: _t, ...noTransition } = scoped;
    expect(() => eraseRuntimeSettings(noTransition, { enabled: true }, {})).toThrow(/needs SESSION_ERASE_WORKER_TRANSITION=1/);
    // Never without the erase worker: scoped alone would lift the refusals with nothing erasing staged copies.
    const { SESSION_ERASE_BYTES_ENABLED: _b, ...noBytes } = scoped;
    expect(() => eraseRuntimeSettings(noBytes, { enabled: true }, {})).toThrow(/SESSION_ERASE_STAGES=scoped needs SESSION_ERASE_BYTES_ENABLED=1/);
    // Still needs the fence, whatever else is set.
    expect(() => eraseRuntimeSettings({ SESSION_ERASE_STAGES: "scoped" }, { enabled: false })).toThrow(/SESSION_ERASE_STAGES=scoped needs SESSION_ERASE_FENCE_ENFORCED=1/);
    expect(() => eraseRuntimeSettings({ SESSION_ERASE_STAGES: "scoped", SESSION_ERASE_BYTES_ENABLED: "1" }, { enabled: false })).toThrow(/SESSION_ERASE_FENCE_ENFORCED=1/);
  });
});

describe("SESSION_ERASE_STAGES on the S3 ledger (selfhost-config.ts)", () => {
  const enabled = {
    RELAYHISTORY_SELFHOST_INGEST: "true", RELAYHISTORY_INGEST_ORIGIN: "https://history.selfhost.test",
    RELAYCONTROL_INTROSPECT_URL: "https://control.selfhost.test", RELAYCONTROL_INTROSPECT_SECRET: "s",
    RELAYHISTORY_INGEST_DATABASE_URL: "postgresql://bulls96_session_ingest:pw@db.internal:5432/postgres",
    SESSION_POSTGRES_TLS_PROFILE: "supabase", LOCKER_BUCKET: "transcripts", INGEST_LEDGER: "s3",
  };
  const erase = { SESSION_ERASE_API_ENABLED: "1", SESSION_ERASE_API_SECRET: SECRET, ...fence, SESSION_ERASE_BYTES_ENABLED: "1", SESSION_ERASE_WORKER_TRANSITION: "1" };

  test("bytes erase runs on s3 + async only with the S3 fence AND scoped stages", async () => {
    const { selfhostIngestConfig } = await import("../../session-ingest/selfhost-config.ts");
    const full = { ...enabled, ...erase, SELFHOST_INGEST_ADMISSION: "async", INGEST_S3_ERASE_FENCE: "on", SESSION_ERASE_STAGES: "scoped" };
    expect(selfhostIngestConfig(full)).toMatchObject({ ledger: "s3", s3EraseFence: true, eraseFenceEnforced: true, eraseBytesEnabled: true, eraseStagesScoped: true,
      admission: { mode: "async" } });
    // Synchronous admission on s3 also needs scoped stages: the global proof lists the inbox, which holds the S3 ledger.
    const { SELFHOST_INGEST_ADMISSION: _a, ...sync } = full;
    expect(selfhostIngestConfig(sync)).toMatchObject({ eraseBytesEnabled: true, eraseStagesScoped: true });
    expect(() => selfhostIngestConfig({ ...sync, SESSION_ERASE_STAGES: "global" })).toThrow(/INGEST_LEDGER=s3 refuses the operator session erase/);
    expect(() => selfhostIngestConfig({ ...full, INGEST_S3_ERASE_FENCE: "off" })).toThrow(/SESSION_ERASE_STAGES=scoped needs INGEST_LEDGER=s3 and INGEST_S3_ERASE_FENCE=on/);
    expect(() => selfhostIngestConfig({ ...full, SESSION_ERASE_STAGES: "global" })).toThrow(/synchronous/);
  });

  test("scoped only on the direct-to-S3 path: the S3 ledger with its erase fence, on an S3 store", async () => {
    const { selfhostIngestConfig } = await import("../../session-ingest/selfhost-config.ts");
    const full = { ...enabled, ...erase, SELFHOST_INGEST_ADMISSION: "async", INGEST_S3_ERASE_FENCE: "on", SESSION_ERASE_STAGES: "scoped" };
    const both = /SESSION_ERASE_STAGES=scoped needs INGEST_LEDGER=s3 and INGEST_S3_ERASE_FENCE=on/;
    // The SQL ledger (explicit, unset or empty), even with async admission lifted by the flag itself.
    const { INGEST_S3_ERASE_FENCE: _f, ...noFence } = full;
    for (const ledger of ["sql", "", undefined]) {
      const { INGEST_LEDGER: _l, ...rest } = noFence;
      expect(() => selfhostIngestConfig(ledger === undefined ? rest : { ...rest, INGEST_LEDGER: ledger })).toThrow(both);
    }
    expect(() => selfhostIngestConfig(noFence)).toThrow(both);
    expect(() => selfhostIngestConfig({ ...full, INGEST_S3_ERASE_FENCE: "off" })).toThrow(both);
    expect(() => selfhostIngestConfig({ ...full, LOCKER_PROVIDER: "azure" })).toThrow(/SESSION_ERASE_STAGES=scoped is not supported with LOCKER_PROVIDER=azure/);
    expect(selfhostIngestConfig(full)).toMatchObject({ eraseStagesScoped: true });
  });

  test("the fence alone (no bytes) on s3 + async stays refused, scoped or not, and the default render is unchanged", async () => {
    const { selfhostIngestConfig } = await import("../../session-ingest/selfhost-config.ts");
    const { SESSION_ERASE_BYTES_ENABLED: _b, ...apiOnly } = erase;
    expect(() => selfhostIngestConfig({ ...enabled, ...apiOnly, SELFHOST_INGEST_ADMISSION: "async", INGEST_S3_ERASE_FENCE: "on", SESSION_ERASE_STAGES: "scoped" }))
      .toThrow(/SESSION_ERASE_STAGES=scoped needs SESSION_ERASE_BYTES_ENABLED=1/);
    expect(() => selfhostIngestConfig({ ...enabled, ...apiOnly, SELFHOST_INGEST_ADMISSION: "async", INGEST_S3_ERASE_FENCE: "on" })).toThrow(/synchronous/);
    expect("eraseStagesScoped" in selfhostIngestConfig(enabled)).toBe(false);
    expect(selfhostIngestConfig({ ...enabled, SESSION_ERASE_STAGES: "global" })).toEqual(selfhostIngestConfig(enabled));
  });
});
