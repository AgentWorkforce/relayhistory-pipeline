/** 174330: Azure publication GC, bound to the generation's stored origin (the 174328 namespace digest). */
import { createHash } from "node:crypto";
import type { LaneContext, LaneManifest } from "../types.ts";
const MIGRATION = "supabase/migrations/20261205174330_publication_azure_gc.sql";
const NAME = "upstream:20261205174330_publication_azure_gc.sql";
const ORIGIN = "supabase/migrations/20261205174329_publication_gc_origin.sql";
function body(sql: string, name: string, tag: string): string {
  const found = sql.match(new RegExp(`CREATE(?: OR REPLACE)? FUNCTION sessions\\.${name}\\([\\s\\S]*?END \\$${tag}\\$;`, "g"));
  if (found?.length !== 1) throw Error("publication Azure GC rollback: exact prior body missing: " + name);
  return found[0]!.replace(/^CREATE(?: OR REPLACE)? FUNCTION/, "CREATE OR REPLACE FUNCTION");
}
async function rollback(ctx: LaneContext): Promise<Record<string, string>> {
  const origin = await ctx.read(ORIGIN);
  const checksum = createHash("sha256").update(ctx.sql).digest("hex");
  return { "supabase/rollbacks/20261205174330_publication_azure_gc.down.sql": [
    "-- Generated rollback: restores the exact 174329 GC bodies, so Azure publication GC is refused again (fail-closed).",
    "-- Safe with retained data: no table, row or object changes. An Azure ticket leased before this rollback cannot",
    "-- finish (55000); its lease expires and its object stays retired and unredacted until 174330 is reapplied.",
    "BEGIN;",
    "DO $rollback_guard$ DECLARE v_sha text; BEGIN",
    " IF to_regclass('sessions.__96bulls_migrations') IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication Azure GC: migration ledger required';END IF;",
    " IF EXISTS(SELECT 1 FROM sessions.__96bulls_migrations WHERE name LIKE 'upstream:%' AND name COLLATE \"C\">'" + NAME + "') THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication Azure GC: later migration applied';END IF;",
    " SELECT sha256 INTO v_sha FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    " IF v_sha IS DISTINCT FROM '" + checksum + "' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='publication Azure GC: own checksum required';END IF;",
    "END $rollback_guard$;",
    body(origin, "ingest_publication_gc_claim_origin", "gc_claim"),
    body(origin, "ingest_publication_gc_finish_origin", "gc_finish"),
    "DELETE FROM sessions.__96bulls_migrations WHERE name='" + NAME + "';",
    "COMMIT;",
  ].join("\n") + "\n" };
}
export const publicationAzureGc: LaneManifest = {
  lane: "publication-azure-gc", owner: "review/azure-combined-candidate (slot174330)", migration: MIGRATION,
  prefixes: [],
  grantSources: [],
  functions: {},
  replaces: {
    "sessions.ingest_publication_gc_claim_origin(jsonb,text,text)": { secdef: true, original: ORIGIN },
    "sessions.ingest_publication_gc_finish_origin(jsonb,text,text)": { secdef: true, original: ORIGIN },
  },
  extraOutputs: rollback,
};
