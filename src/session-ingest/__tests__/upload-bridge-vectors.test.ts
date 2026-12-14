/**
 * The relayhistory-cloud inbox bridge re-implements three pipeline checks (inbox-bridge.ts validOrgMarker,
 * journalSeq, rawZstdFrame). docs/contracts/relay-upload-inbox-v1.bridge-vectors.json records what the PIPELINE
 * decides for each case; this file proves the fixture against the pipeline's own code, and relayhistory-cloud pins
 * its copies to a verbatim copy of the fixture. A change to any of these checks here must update the fixture,
 * which then fails the bridge's test until the bridge follows.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { zstdDecompressSync } from "node:zlib";
import { rawZstdFrame } from "@rhc/lib/pipeline/raw-chunks.ts";
import { objectKey } from "../../shared/vendor.ts";
import { journalKey, witnessPrivacyJournal } from "../async-admission.ts";
import { validOrgFenceAuthority } from "../ledger-s3.ts";
import { TENANT, scratchStore } from "./support.ts";

const BV = JSON.parse(readFileSync(join(import.meta.dir, "../../../docs/contracts/relay-upload-inbox-v1.bridge-vectors.json"), "utf8")) as {
  markers: { name: string; orgId: string; doc: unknown; valid: boolean }[];
  journals: { name: string; doc: unknown; seq: number | null }[];
  rawZstdFrames: { name: string; char: string; length: number; frameBytes: number; frameSha256: string; frameHex?: string }[];
};
const ROOT = "96bulls";
const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach((f) => f()));

describe("bridge vectors: markers", () => {
  for (const m of BV.markers) {
    test(`${m.name}: ${m.valid ? "selects" : "does not select"} the org`, () => {
      expect(validOrgFenceAuthority(m.doc) && (m.doc as { orgId?: unknown }).orgId === m.orgId).toBe(m.valid);
    });
  }
  test("coverage by field: for every marker field, a vector differing from the valid one in that field alone is refused", () => {
    const valids = BV.markers.filter((m) => m.valid);
    expect(valids).toHaveLength(1);
    const valid = valids[0]!.doc as Record<string, unknown>;
    const fields = Object.keys(valid);
    // The marker's whole shape: the org it is stored under plus every fence-authority field (ledger-s3.ts AUTHORITY_FIELDS).
    expect(fields.sort()).toEqual(["controlMirror", "fenceBackfill", "orgId", "ownershipBackfill", "rearmSweeper", "revisionBackfill", "revisionLayout", "v", "workerHttpAdmission", "writtenAtMs"]);
    for (const field of fields) {
      const single = BV.markers.filter((m) => {
        const doc = m.doc as Record<string, unknown> | null;
        if (!doc || typeof doc !== "object" || Array.isArray(doc)) return false;
        const keys = Object.keys(doc);
        return keys.length === fields.length && fields.every((k) => k in doc) && fields.every((k) => (k === field) !== (JSON.stringify(doc[k]) === JSON.stringify(valid[k])));
      });
      expect(single.length, `no single-field vector for ${field}`).toBeGreaterThan(0);
      expect(single.every((m) => !m.valid)).toBe(true);
    }
  });
});

describe("bridge vectors: privacy journals (the witness seq)", () => {
  for (const j of BV.journals) {
    test(`${j.name}: ${j.seq === null ? "refused (privacy_journal_invalid)" : `seq ${j.seq}`}`, async () => {
      const s = scratchStore();
      cleanups.push(s.done);
      await s.store.put(objectKey(journalKey(ROOT, TENANT)), new TextEncoder().encode(JSON.stringify(j.doc)), { contentType: "application/json" });
      const read = witnessPrivacyJournal(s.store, ROOT, TENANT);
      if (j.seq === null) await expect(read).rejects.toThrow("privacy_journal_invalid");
      else expect(await read).toBe(j.seq);
    });
  }
  test("an absent journal is seq 0 (the bridge counts absence as 0 too)", async () => {
    const s = scratchStore();
    cleanups.push(s.done);
    expect(await witnessPrivacyJournal(s.store, ROOT, TENANT)).toBe(0);
  });
});

describe("bridge vectors: raw zstd frames", () => {
  for (const f of BV.rawZstdFrames) {
    test(`${f.name}: the pipeline's rawZstdFrame builds the same bytes, and the consumer's decoder reads them back`, () => {
      const input = new TextEncoder().encode(f.char.repeat(f.length));
      const frame = rawZstdFrame(input);
      expect(frame.byteLength).toBe(f.frameBytes);
      expect(createHash("sha256").update(frame).digest("hex")).toBe(f.frameSha256);
      if (f.frameHex !== undefined) expect(Buffer.from(frame).toString("hex")).toBe(f.frameHex);
      expect(Buffer.from(zstdDecompressSync(frame)).equals(Buffer.from(input))).toBe(true);
    });
  }
});
