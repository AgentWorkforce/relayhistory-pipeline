/** Operator erase with summary/status workers: install mode, receipt classes, sweep (slot 20261208030000). */
import type { LaneManifest } from "../types.ts";

const MIGRATION = "supabase/migrations/20261208030000_operator_erase_unverified_receipts.sql";
const INGEST = { secdef: true, grants: ["bulls96_session_ingest"] } as const;
const INTERNAL_DEFINER = { secdef: true, grants: [] } as const;
const INTERNAL = { secdef: false, grants: [] } as const;

export const operatorEraseUnverifiedReceipts: LaneManifest = {
  lane: "operator-erase-unverified-receipts",
  owner: "sessions-erase-worker-fence (design rev 7 cut 1, slot 20261208030000)",
  migration: MIGRATION,
  prefixes: [
    "sessions.operator_erase_install_mode_guard(", "sessions.ingest_operator_sweep_row_guard(",
    "sessions.operator_erase_eligible_v1(", "sessions.operator_erase_worker_history_v1(",
    "sessions.operator_erase_mode_text(", "sessions.operator_erase_install_mode_v1(",
    "sessions.operator_erase_receipt_class(", "sessions.operator_erase_admission_v1(",
    "sessions.operator_erase_record_unverified_core(", "sessions.ingest_operator_runtime_record_unverified(",
    "sessions.ingest_operator_runtime_record_unverified_azure(", "sessions.ingest_operator_sweep_end(",
    "sessions.ingest_operator_sweep_claim(", "sessions.ingest_operator_sweep_settle(", "sessions.ingest_operator_sweep_authorize(",
    "sessions.operator_erase_select_worker_transition_v1(",
  ],
  grantSources: [{ path: MIGRATION, roles: ["bulls96_session_ingest"] }],
  functions: {
    "sessions.operator_erase_install_mode_guard()": INTERNAL,
    "sessions.ingest_operator_sweep_row_guard()": INTERNAL,
    "sessions.operator_erase_eligible_v1(text,text,text,text)": INTERNAL,
    "sessions.operator_erase_worker_history_v1()": INGEST,
    "sessions.operator_erase_mode_text()": INTERNAL_DEFINER,
    "sessions.operator_erase_install_mode_v1()": INGEST,
    "sessions.operator_erase_receipt_class()": INTERNAL_DEFINER,
    "sessions.operator_erase_admission_v1(boolean)": INGEST,
    "sessions.operator_erase_record_unverified_core(text,text,text,text,boolean,boolean)": INTERNAL,
    "sessions.ingest_operator_runtime_record_unverified(text,text,text,text,uuid,boolean)": INGEST,
    "sessions.ingest_operator_runtime_record_unverified_azure(text,text,text,text,uuid,text,text,boolean)": INGEST,
    "sessions.ingest_operator_sweep_end(text,text,text,text,text)": INTERNAL,
    "sessions.ingest_operator_sweep_claim(uuid,text,text)": INGEST,
    "sessions.ingest_operator_sweep_settle(text,text,text,text,integer,uuid,text,bigint,text)": INGEST,
    "sessions.ingest_operator_sweep_authorize(text,text,text,text,integer,uuid)": INGEST,
    // Owner only: the one-way worker-transition selection (supabase/operations/operator_erase_select_worker_transition.sql).
    "sessions.operator_erase_select_worker_transition_v1(boolean,text,text)": INTERNAL,
  },
  replaces: {
    "sessions.ingest_operator_erase_render(text,text,text,text)": {
      secdef: false,
      original: "supabase/migrations/20261105050000_operator_session_erase.sql",
    },
  },
};
