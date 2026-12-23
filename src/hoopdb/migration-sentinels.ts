/**
 * One immutable catalog sentinel per schema step: a read-only predicate that is false
 * before the step and true from the step on (it stays true after every later step).
 * The migrator refuses (unledgered_schema) when an unrecorded step's sentinel is
 * already true, which catches steps the CREATE inventory can't see: ALTER-only steps
 * and CREATE OR REPLACE replacements.
 *
 * Tests prove, on PGlite and on real PostgreSQL 15 and 17:
 * - the table names every schema step;
 * - each sentinel is false after the steps before it and true after it, and all of
 *   them are true after the full set;
 * - for each ALTER or replacement step, an honestly applied and ledgered state is
 *   accepted, and an applied-but-unledgered state is refused before any write.
 *
 * Adding a migration means adding its sentinel here; the coverage test fails until you
 * do.
 */
const relation = (name: string) =>
  `SELECT to_regclass('${name}') IS NOT NULL AS applied`;
const column = (table: string, col: string) =>
  `SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('${table}') AND attname = '${col}' AND NOT attisdropped) AS applied`;
const fn = (schema: string, name: string) =>
  `SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = '${schema}' AND p.proname = '${name}') AS applied`;

export interface Sentinel {
  /** What the step leaves behind that no earlier step does. */
  evidence: string;
  /** A read-only query returning one row with a boolean `applied`. */
  sql: string;
}

/** An index that an unledgered step may find already built out of band, and adopt. */
export interface AdoptableIndex {
  /** Index name, in the sessions schema. */
  name: string;
  /** The table it must be on, schema-qualified. */
  table: string;
  /** Exactly what pg_get_indexdef must return for it. */
  def: string;
}

const CLAIM_BOOTSTRAP_ORG_INDEXES_STEP =
  "upstream:20261105044020_claim_bootstrap_org_indexes.sql";
const BUFFERED_STAGES_SESSION_FIRST_STEP =
  "upstream:20261105044040_buffered_stages_session_first.sql";
const COORDINATION_FACT_READERS_STEP =
  "upstream:20261105047000_coordination_fact_readers.sql";
const OPERATOR_USER_ERASE_INDEXES_STEP =
  "upstream:20261105058000_operator_user_erase_indexes.sql";
const fkIndex = (name: string, table: string, column: string): AdoptableIndex => ({
  name,
  table: `sessions.${table}`,
  def: `CREATE INDEX ${name} ON sessions.${table} USING btree (${column})`,
});
const orgIndex = (table: string, columns: string): AdoptableIndex => ({
  name: `${table}_org_id_idx`,
  table: `sessions.${table}`,
  def: `CREATE INDEX ${table}_org_id_idx ON sessions.${table} USING btree (${columns})`,
});

/**
 * The reviewed allowance for indexes built out of band before the migration that names
 * them is ledgered (an operator CREATE INDEX CONCURRENTLY on a large production table:
 * the migrator is transactional and cannot build concurrently). For the step listed here,
 * and only for these names, sequencePreflight accepts a present-but-unledgered index when
 * it is the only index of that name, sits in sessions on exactly that table, is valid,
 * ready and live, and its pg_get_indexdef is exactly `def`. Anything else of that name is
 * still unledgered_schema. The step's migration adopts the same definitions (it skips an
 * exact valid index without locking its table, creates a missing one, and raises
 * otherwise); a test keeps the two byte-identical.
 *
 * Claim-bootstrap org_id probes, 20261105044020 (packet:
 * docs/packets/claim-bootstrap-org-index-packet-20261108.md), in the operator's build order.
 * Buffered stages session-first records GIN, 20261105044040 (packet:
 * docs/handoffs/buffered-stages-session-first-044040/operator-packet.md).
 */
export const ADOPTABLE_INDEXES: Readonly<Record<string, readonly AdoptableIndex[]>> = {
  [CLAIM_BOOTSTRAP_ORG_INDEXES_STEP]: [
    orgIndex("ingest_history_mask_pages", "org_id"),
    orgIndex("ingest_history_plans", "org_id, workspace_id, user_id"),
    orgIndex("ingest_seed_captures", "org_id"),
    orgIndex("ingest_publication_attempts", "org_id, workspace_id, user_id"),
    orgIndex("ingest_publication_generations", "org_id, workspace_id, user_id"),
    orgIndex("ingest_stage_intents", "org_id, workspace_id, user_id"),
    orgIndex("ingest_custody_records", "org_id, workspace_id, user_id"),
    orgIndex("ingest_lazy_native_slots", "org_id"),
  ],
  [BUFFERED_STAGES_SESSION_FIRST_STEP]: [
    {
      name: "ingest_claim_attempts_records_gin_idx",
      table: "sessions.ingest_claim_attempts",
      def: "CREATE INDEX ingest_claim_attempts_records_gin_idx ON sessions.ingest_claim_attempts USING gin (records jsonb_path_ops)",
    },
  ],
  [COORDINATION_FACT_READERS_STEP]: [
    {
      name: "session_event_facts_coordination_writes_idx",
      table: "sessions.session_event_facts",
      def: "CREATE INDEX session_event_facts_coordination_writes_idx ON sessions.session_event_facts USING btree (org_id, workspace_id, ts, row_id) WHERE (cardinality(files_touched) > 0)",
    },
    {
      name: "session_output_facts_coordination_outcomes_idx",
      table: "sessions.session_output_facts",
      def: "CREATE INDEX session_output_facts_coordination_outcomes_idx ON sessions.session_output_facts USING btree (org_id, workspace_id, ts, row_id) WHERE (fact_kind = ANY (ARRAY['commit'::text, 'outcome'::text]))",
    },
  ],
  // Operator per-user erase support indexes (ten foreign-key, one un-owned-slot lookup, four key_material lookups, one ord-seat candidate-key lookup), 20261105058000 (packet:
  // docs/packets/operator-user-erase-index-packet.md), in the step's build order.
  [OPERATOR_USER_ERASE_INDEXES_STEP]: [
    fkIndex("ingest_receipt_ord_seats_key_sha256_idx", "ingest_receipt_ord_seats", "key_sha256"),
    fkIndex("ingest_receipt_record_heads_winner_key_sha256_idx", "ingest_receipt_record_heads", "winner_key_sha256"),
    fkIndex("ingest_lazy_native_slots_current_seat_key_idx", "ingest_lazy_native_slots", "current_seat_key"),
    fkIndex("ingest_lazy_ack_decisions_native_key_sha256_idx", "ingest_lazy_ack_decisions", "native_key_sha256"),
    fkIndex("ingest_lazy_ack_decisions_seat_key_sha256_idx", "ingest_lazy_ack_decisions", "seat_key_sha256"),
    {
      name: "ingest_stage_intents_parent_stage_token_idx",
      table: "sessions.ingest_stage_intents",
      def: "CREATE INDEX ingest_stage_intents_parent_stage_token_idx ON sessions.ingest_stage_intents USING btree (parent_stage_token) WHERE (parent_stage_token IS NOT NULL)",
    },
    {
      name: "ingest_stage_intents_gc_replacement_stage_token_idx",
      table: "sessions.ingest_stage_intents",
      def: "CREATE INDEX ingest_stage_intents_gc_replacement_stage_token_idx ON sessions.ingest_stage_intents USING btree (gc_replacement_stage_token) WHERE (gc_replacement_stage_token IS NOT NULL)",
    },
    fkIndex("ingest_stage_intents_batch_idx", "ingest_stage_intents", "org_id, workspace_id, origin_id, batch_id"),
    {
      name: "ingest_buffer_outbox_active_stage_token_idx",
      table: "sessions.ingest_buffer_outbox",
      def: "CREATE INDEX ingest_buffer_outbox_active_stage_token_idx ON sessions.ingest_buffer_outbox USING btree (active_stage_token) WHERE (active_stage_token IS NOT NULL)",
    },
    fkIndex("ingest_history_plans_stage_token_idx", "ingest_history_plans", "stage_token"),
    {
      name: "ingest_lazy_native_slots_unowned_origin_idx",
      table: "sessions.ingest_lazy_native_slots",
      def: "CREATE INDEX ingest_lazy_native_slots_unowned_origin_idx ON sessions.ingest_lazy_native_slots USING btree (org_id, workspace_id, origin_id) WHERE (current_owner IS NULL)",
    },
    {
      name: "ingest_receipt_seats_key_material_user_idx",
      table: "sessions.ingest_receipt_seats",
      def: "CREATE INDEX ingest_receipt_seats_key_material_user_idx ON sessions.ingest_receipt_seats USING btree (((key_material ->> 3)), ((key_material ->> 4)), ((key_material ->> 5)))",
    },
    {
      name: "ingest_receipt_seats_key_material_origin_idx",
      table: "sessions.ingest_receipt_seats",
      def: "CREATE INDEX ingest_receipt_seats_key_material_origin_idx ON sessions.ingest_receipt_seats USING btree (((key_material ->> 3)), ((key_material ->> 4)), ((key_material ->> 6)))",
    },
    {
      name: "ingest_receipt_record_heads_key_material_user_idx",
      table: "sessions.ingest_receipt_record_heads",
      def: "CREATE INDEX ingest_receipt_record_heads_key_material_user_idx ON sessions.ingest_receipt_record_heads USING btree (((key_material ->> 3)), ((key_material ->> 4)), ((key_material ->> 5)))",
    },
    {
      name: "ingest_receipt_record_heads_key_material_origin_idx",
      table: "sessions.ingest_receipt_record_heads",
      def: "CREATE INDEX ingest_receipt_record_heads_key_material_origin_idx ON sessions.ingest_receipt_record_heads USING btree (((key_material ->> 3)), ((key_material ->> 4)), ((key_material ->> 6)))",
    },
    fkIndex("ingest_receipt_ord_seats_candidate_key_idx", "ingest_receipt_ord_seats", "candidate_key_sha256"),
  ],
};

/**
 * Objects a step's own rollback deliberately keeps (an audit artifact), which an unledgered re-apply of that step
 * therefore finds present. For the step listed here, and only for these inventory keys (the migrator's
 * `kind:name[@on]`), sequencePreflight does not count a present object as unledgered_schema. The step's migration
 * creates each one only if absent (IF NOT EXISTS / OR REPLACE) and verifies the retained shape and owner itself
 * (55000 otherwise). The step's sentinel must name objects its rollback DOES drop, so it still detects an
 * unledgered apply.
 *
 * 20261105062300 (docs/handoffs/incremental-search-indexing.md §8): sessions.search_stage_archive and its seal are
 * created by the up and never dropped by the down; its sentinel is the cursor and archive_search_stage_v1(), which
 * the down drops.
 */
export const RETAINED_BY_ROLLBACK: Readonly<Record<string, readonly string[]>> = {
  "upstream:20261105062300_search_index_stage.sql": [
    "relation:sessions.search_stage_archive",
    "index:search_stage_archive_pkey",
    "index:search_stage_archive_one_manifest",
    "function:sessions.search_stage_archive_seal_v1",
    "trigger:search_stage_archive_seal@sessions.search_stage_archive",
    "trigger:search_stage_archive_seal_truncate@sessions.search_stage_archive",
  ],
  // 20261105062320 (docs/design/org-admission-hold.md section 6): the hold history and its immutability guard are kept
  // by the down as inert history; its sentinel is the check function and the batch backstop trigger, which it drops.
  "upstream:20261105062320_ingest_org_admission_fences.sql": [
    "relation:sessions.ingest_org_admission_holds",
    "relation:sessions.ingest_org_admission_hold_events",
    "index:ingest_org_admission_holds_pkey",
    "index:ingest_org_admission_holds_request_id_key",
    "index:ingest_org_admission_holds_live",
    "index:ingest_org_admission_hold_events_pkey",
    "function:sessions.ingest_org_admission_hold_guard",
    "trigger:ingest_org_admission_holds_guard@sessions.ingest_org_admission_holds",
    "trigger:ingest_org_admission_holds_truncate@sessions.ingest_org_admission_holds",
    "trigger:ingest_org_admission_hold_events_guard@sessions.ingest_org_admission_hold_events",
    "trigger:ingest_org_admission_hold_events_truncate@sessions.ingest_org_admission_hold_events",
  ],
  // 20261105062340: the erasure history, its coverage and bindings and their immutability guard are kept by the down as
  // inert history; its sentinel is the bind function and the recorder on upload_deletions, which it drops.
  "upstream:20261105062340_ingest_org_erasure_history.sql": [
    "relation:sessions.ingest_org_erasure_history",
    "relation:sessions.ingest_org_erasure_history_coverage",
    "relation:sessions.ingest_org_erasure_history_bindings",
    "index:ingest_org_erasure_history_org",
    "index:ingest_org_erasure_history_bindings_pkey",
    "function:sessions.ingest_org_erasure_history_guard",
    "trigger:ingest_org_erasure_history_guard@sessions.ingest_org_erasure_history",
    "trigger:ingest_org_erasure_history_truncate@sessions.ingest_org_erasure_history",
    "trigger:ingest_org_erasure_history_coverage_guard@sessions.ingest_org_erasure_history_coverage",
    "trigger:ingest_org_erasure_history_coverage_truncate@sessions.ingest_org_erasure_history_coverage",
    "trigger:ingest_org_erasure_history_bindings_guard@sessions.ingest_org_erasure_history_bindings",
    "trigger:ingest_org_erasure_history_bindings_truncate@sessions.ingest_org_erasure_history_bindings",
  ],
};

/** How an ADOPTABLE_INDEXES step is prebuilt, and what else its CREATE inventory names. */
export interface AdoptableIndexStep {
  /** The out-of-band CONCURRENTLY packet the index_prebuild_required refusal names. */
  packet: string;
  /**
   * Functions the step only REPLACES (CREATE OR REPLACE of a function an earlier, ledgered step
   * created). They are the only non-index inventory an adoptable step may have; their existence is
   * not evidence that the step ran, so the step's sentinel must detect the replaced bodies instead.
   * A step that replaces anything never has its sentinel overridden by index adoptability.
   */
  replaces: readonly string[];
  /** New functions the same step creates. They may be absent while its indexes are prebuilt. */
  creates?: readonly string[];
  /**
   * Exact-body adoption, for replaced functions only. When the body sentinel fires, the step is still
   * treated as not applied (so it runs normally and writes its ledger row) if, and only if, EVERY entry
   * here is live with prosrc byte-identical to the step file's own `AS $tag$ ... $tag$` body (parsed from
   * the file at guard time), plpgsql, SECURITY DEFINER, STABLE, proconfig exactly [config], and owned by
   * the migrating role. Anything else keeps the unledgered_schema refusal. The step's CREATE OR REPLACE
   * re-applies the file's bytes either way; the ACL (which CREATE OR REPLACE keeps) is left to the
   * run-time exact-manifest check.
   */
  exactBodies?: readonly ExactBody[];
}

/** One replaced function whose out-of-band, byte-identical apply an adoptable step accepts. */
export interface ExactBody {
  /** to_regprocedure() input, schema-qualified. */
  fn: string;
  /** The dollar-quote tag of the body in the step file (`AS $tag$`). */
  tag: string;
  /** The single expected proconfig entry. */
  config: string;
}

/** One entry per ADOPTABLE_INDEXES step (a test keeps the key sets equal). */
export const ADOPTABLE_INDEX_STEPS: Readonly<Record<string, AdoptableIndexStep>> = {
  [CLAIM_BOOTSTRAP_ORG_INDEXES_STEP]: {
    packet: "claim-bootstrap index packet docs/packets/claim-bootstrap-org-index-packet-20261108.md, PR #407",
    replaces: [],
  },
  [BUFFERED_STAGES_SESSION_FIRST_STEP]: {
    packet: "buffered-stages session-first operator packet docs/handoffs/buffered-stages-session-first-044040/operator-packet.md",
    replaces: ["sessions.buffered_sessions_for", "sessions.buffered_session_stages_for"],
    // Packet A's out-of-band apply is stages only (the sentinel needs both, so it never fires); a
    // byte-identical apply of both is adopted here instead of refused.
    exactBodies: [
      {
        fn: "sessions.buffered_sessions_for(text,timestamp with time zone,text,text,integer,text,text,text,text,text,boolean,text)",
        tag: "buffered_sessions",
        config: "search_path=pg_catalog, sessions, pg_temp",
      },
      {
        fn: "sessions.buffered_session_stages_for(text,text,text,text,text,text,text,text,boolean,text)",
        tag: "buffered_stages",
        config: "search_path=pg_catalog, sessions, pg_temp",
      },
    ],
  },
  [COORDINATION_FACT_READERS_STEP]: {
    packet: "coordination fact-reader index packet docs/coordination-overlap-detection.md",
    replaces: [],
    creates: ["sessions.coordination_write_facts_for", "sessions.coordination_output_facts_for"],
  },
  [OPERATOR_USER_ERASE_INDEXES_STEP]: {
    packet: "operator user erase index packet docs/packets/operator-user-erase-index-packet.md",
    replaces: [],
  },
};

/**
 * Read-only catalog lookup (pg_class, pg_index, pg_constraint; no table lock): one row for the declared
 * index ($1 name, $2 schema-qualified table, $3 def), with `state` and `table_exists`. `state` mirrors the
 * step's own decision (20261105044020) and is one of:
 *   absent     no relation of that name in sessions (the step creates it, or refuses on a populated table);
 *   adoptable  the only index of that name anywhere, a plain index in sessions on exactly that table,
 *              pg_get_indexdef exactly `def`, valid, ready and live, and backing no constraint;
 *   not_ready  exact definition and table but INVALID or not ready: a failed CONCURRENTLY build, or one
 *              still running (check pg_stat_progress_create_index before dropping anything);
 *   mismatch   anything else of that name: another relkind, another table or definition, a second index
 *              of that name in another schema, or an index backing a constraint (an EXCLUDE ... WITH =
 *              btree index deparses exactly like the declared one; it is never adopted).
 */
export const ADOPTABLE_INDEX_STATE_SQL = `SELECT CASE
    WHEN r.oid IS NULL THEN 'absent'
    WHEN r.relkind <> 'i' THEN 'mismatch'
    WHEN (SELECT count(*) FROM pg_class WHERE relname = $1 AND relkind IN ('i', 'I')) <> 1 THEN 'mismatch'
    WHEN i.indexrelid IS NULL OR i.indrelid IS DISTINCT FROM to_regclass($2)
      OR pg_get_indexdef(i.indexrelid) IS DISTINCT FROM $3::text THEN 'mismatch'
    WHEN i.indisexclusion OR EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid) THEN 'mismatch'
    WHEN NOT (i.indisvalid AND i.indisready AND i.indislive) THEN 'not_ready'
    ELSE 'adoptable' END AS state,
  to_regclass($2) IS NOT NULL AS table_exists
  FROM (SELECT 1) one
  LEFT JOIN pg_class r ON r.relnamespace = to_regnamespace('sessions') AND r.relname = $1
  LEFT JOIN pg_index i ON i.indexrelid = r.oid`;

/** All of a step's adoptable indexes are present, exact, valid and ready, and back no constraint. */
const adoptableIndexesSentinel = (step: string) =>
  `SELECT count(*) = ${ADOPTABLE_INDEXES[step]!.length} AS applied FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
    WHERE c.relnamespace = to_regnamespace('sessions') AND i.indisvalid AND i.indisready AND i.indislive
      AND NOT i.indisexclusion AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid)
      AND (c.relname, i.indrelid, pg_get_indexdef(i.indexrelid)) IN (${ADOPTABLE_INDEXES[step]!.map((x) => `('${x.name}', to_regclass('${x.table}'), '${x.def}')`).join(", ")})`;

export const MIGRATION_SENTINELS: Record<string, Sentinel> = {
  "96bulls:0005_operator_session_erase_guards.sql": { evidence: "table sessions.session_erasure_optional_guards", sql: relation("sessions.session_erasure_optional_guards") },
  "96bulls:0006_summary_regeneration.sql": { evidence: "ALTER-only: column sessions.session_summaries.degraded", sql: column("sessions.session_summaries", "degraded") },
  "96bulls:0007_summary_erase_cutover.sql": { evidence: "view sessions.session_summaries_runtime", sql: relation("sessions.session_summaries_runtime") },
  "upstream:20261105050020_operator_session_erase_runtime.sql": { evidence: "table sessions.session_erasure_writes", sql: relation("sessions.session_erasure_writes") },
  "upstream:20261105041000_ingest_privacy_authority.sql": {
    evidence: "table sessions.ingest_privacy_authority + lazy-current adoption uses the EXACT source-table list (no prefix)",
    sql: "SELECT to_regclass('sessions.ingest_privacy_authority') IS NOT NULL AND (SELECT count(*)=2 FROM pg_proc WHERE oid IN(to_regprocedure('sessions.ingest_lazy_user(jsonb,text,jsonb)'),to_regprocedure('sessions.ingest_lazy_begin(jsonb,text)')) AND position('NOT IN(''ingest_frozen_source_records''' in prosrc)>0 AND position('''ingest_frozen_source_owned_sessions'')' in prosrc)>0 AND position('NOT LIKE ''ingest' in prosrc)=0) AS applied",
  },
  "upstream:20261105040000_ingest_lazy_source_tables.sql": {
    evidence: "replacement: lazy-current adoption checks exclude the source-side tables",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_lazy_user(jsonb,text,jsonb)') AND prosrc LIKE '%ingest_source_control_heads%') AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_lazy_begin(jsonb,text)') AND prosrc LIKE '%ingest_source_control_heads%') AS applied",
  },
  "upstream:20261105034000_session_directory_read_api.sql": {evidence:"function sessions.list_session_directory_for",sql:fn("sessions","list_session_directory_for")},
  "upstream:20261105039000_buffered_gc_single_candidate.sql": {
    evidence: "replacement: GC claim has its single-candidate advisory admission domain",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_buffer_gc_claim(jsonb)') AND prosecdef AND prosrc LIKE '%96bulls:buffer-gc-user-v1%') AS applied",
  },
  "upstream:20261105045010_buffered_search_feed_same_second.sql": {
    evidence: "replacement: buffered_search_feed_stage returns the sameSecond sibling counts",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.buffered_search_feed_stage(jsonb)') AND prosecdef AND prosrc LIKE '%''sameSecond''%') AS applied",
  },
  "upstream:20261105043850_ingest_acquisition_owner.sql": { evidence: "table sessions.ingest_acquisition_owners", sql: relation("sessions.ingest_acquisition_owners") },
  "upstream:20261105044100_session_brief_summary_read.sql": { evidence: "summary read RPC and recorded catalog title storage/invalidation", sql: "SELECT to_regprocedure('sessions.session_brief_summary_for(text,text,text)') IS NOT NULL AND to_regprocedure('sessions.session_directory_recorded_title_invalidate()') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid=to_regclass('sessions.session_directory') AND attname='recorded_catalog_title' AND NOT attisdropped) AND EXISTS(SELECT 1 FROM pg_catalog.pg_trigger WHERE tgrelid=to_regclass('sessions.session_directory') AND tgname='session_directory_recorded_title_invalidate' AND NOT tgisinternal) AS applied" },
  "upstream:20261105043000_brief_titles.sql": { evidence: "column sessions.session_briefs.origin", sql: column("sessions.session_briefs", "origin") },
  "upstream:20261105043500_lazy_claim_clock_narrowing.sql": {
    evidence: "replacement: lazy claim reads the seat clock under KEY SHARE with one advisory lock per (org, workspace, origin)",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_lazy_records(jsonb)') AND NOT prosecdef AND prosrc LIKE '%lazy-native-origin-v1%') AS applied",
  },
  "upstream:20261105043700_owner_buffered_read.sql": { evidence: "function sessions.buffered_sessions_for", sql: "SELECT to_regprocedure('sessions.buffered_sessions_for(text,timestamptz,text,text,integer,text,text,text,text,text,boolean,text)') IS NOT NULL AS applied" },
  "upstream:20261105043800_lazy_ack_clock_no_key_update.sql": {
    evidence: "replacement: staged ACK locks the seat clock FOR NO KEY UPDATE (claims' KEY SHARE no longer queues behind it), then the bounded origin advisory lock before any slot",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_lazy_ack_batch(jsonb)') AND NOT prosecdef AND prosrc LIKE '%WHERE singleton FOR NO KEY UPDATE;%' AND prosrc LIKE '%pg_advisory_xact_lock(hashtextextended(jsonb_build_array(''96bulls:lazy-native-origin-v1'',p->>''org_id'',p->>''workspace_id'',p->>''origin_id'')::text,0));%') AS applied",
  },
  "upstream:20261105043860_buffered_search_gate.sql": { evidence: "function sessions.buffered_search_gate_for", sql: "SELECT to_regprocedure('sessions.buffered_search_gate_for(text,text,text,text,text,text,text,text,boolean,text,jsonb)') IS NOT NULL AS applied" },
  "upstream:20261105043870_buffered_search_feed_cursor.sql": { evidence: "table sessions.buffered_search_feed_cursors", sql: relation("sessions.buffered_search_feed_cursors") },
  "upstream:20261105043880_ingest_bookkeeping_cleanup.sql": {
    evidence: "table sessions.ingest_bookkeeping_retired_claims + Babysitter register carries the retirement interlock",
    sql: "SELECT to_regclass('sessions.ingest_bookkeeping_retired_claims') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_babysitter_retention_register(jsonb)') AND prosecdef AND prosrc LIKE '%ingest_bookkeeping_claim_lock_key%') AS applied",
  },
  "upstream:20261105044030_ingest_generation_overlap.sql": { evidence: "table sessions.ingest_generation_overlap_windows", sql: relation("sessions.ingest_generation_overlap_windows") },
  "upstream:20261105043890_buffered_search_gate_retired_witness.sql": {
    evidence: "replacement: buffered_search_gate_for hides claims with an ingest_bookkeeping_retired_claims tombstone (drop reason retired)",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.buffered_search_gate_for(text,text,text,text,text,text,text,text,boolean,text,jsonb)') AND prosecdef AND prosrc LIKE '%ingest_bookkeeping_retired_claims%') AS applied",
  },
  "upstream:20261105024000_session_brief_documents.sql": { evidence: "table sessions.session_brief_document_outbox", sql: relation("sessions.session_brief_document_outbox") },
  "upstream:20261105025000_canonical_feature_journal.sql": { evidence: "table sessions.canonical_feature_journal", sql: relation("sessions.canonical_feature_journal") },
  "upstream:20261105026000_canonical_history_lineage.sql": { evidence: "table sessions.ingest_history_carriers", sql: relation("sessions.ingest_history_carriers") },
  "upstream:20261105030000_canonical_feature_consumer_acks.sql": { evidence: "table sessions.canonical_feature_copy_state", sql: relation("sessions.canonical_feature_copy_state") },
  "upstream:20261105031000_desktop_catalog_forget_reproject.sql": { evidence: "table sessions.session_desktop_catalog_reproject", sql: relation("sessions.session_desktop_catalog_reproject") },
  "upstream:20261105032000_session_large_read_routing_fixes.sql": { evidence: "table sessions.session_large_read_scope_errors", sql: relation("sessions.session_large_read_scope_errors") },
  "upstream:20261105035000_semantic_copy_state.sql": {evidence:"table sessions.search_feature_copy_state",sql:relation("sessions.search_feature_copy_state")},
  "upstream:20261105036000_canonical_consumer_lease.sql": { evidence: "table sessions.canonical_feature_consumer_lease", sql: relation("sessions.canonical_feature_consumer_lease") },
  "upstream:20261105037000_session_directory_document_pool.sql": { evidence: "function sessions.canonical_feature_document_finish", sql: "SELECT to_regprocedure('sessions.canonical_feature_document_finish(bigint,jsonb,text,text,text,text,text)') IS NOT NULL AS applied" },
  "upstream:20261105038000_claim_attempt_records_retirement.sql": { evidence: "column sessions.ingest_claim_attempts.records_retired_at", sql: column("sessions.ingest_claim_attempts", "records_retired_at") },
  "upstream:20261105042000_babysitter_evidence_retention.sql": { evidence: "table sessions.babysitter_retention_objects", sql: relation("sessions.babysitter_retention_objects") },
  "upstream:20261105010000_frozen_source_custody.sql": {evidence:"table sessions.ingest_frozen_source_completeness",sql:relation("sessions.ingest_frozen_source_completeness")},
  "upstream:20261104055000_lazy_current_custody.sql": {evidence:"table sessions.ingest_lazy_policy",sql:relation("sessions.ingest_lazy_policy")},
  "upstream:20261104054000_ingest_custody_baseline.sql": {evidence:"table sessions.ingest_custody_imports",sql:relation("sessions.ingest_custody_imports")},
  "upstream:20261104053000_ingest_first_ack_seats.sql": {evidence:"table sessions.ingest_receipt_seat_clock",sql:relation("sessions.ingest_receipt_seat_clock")},
  "upstream:20261104052000_ordered_ingest_controls.sql": {evidence:"column sessions.ingest_buffer_admission.control_epoch",sql:column("sessions.ingest_buffer_admission","control_epoch")},
  "upstream:20261104060000_ingest_canonical_publication.sql": {evidence:"table sessions.ingest_publication_heads",sql:relation("sessions.ingest_publication_heads")},
  "upstream:20261104051000_ingest_buffer_gc.sql": {evidence:"column sessions.ingest_stage_intents.gc_lease_token",sql:column("sessions.ingest_stage_intents","gc_lease_token")},
  "upstream:20261105021000_session_large_read_jobs.sql": { evidence: "table sessions.session_large_read_jobs", sql: relation("sessions.session_large_read_jobs") },
  "upstream:20261105023000_session_analysis_publications.sql": { evidence: "table sessions.session_analysis_publications", sql: relation("sessions.session_analysis_publications") },
  "upstream:20261105022000_session_desktop_catalog.sql": { evidence: "column sessions.session_directory.catalog_read_version", sql: column("sessions.session_directory", "catalog_read_version") },
  "upstream:20261105020000_session_replay_pages.sql": { evidence: "table sessions.session_replay_publications", sql: relation("sessions.session_replay_publications") },
  "upstream:20261025000000_sessions_index.sql": {
    evidence: "table sessions.session_index",
    sql: relation("sessions.session_index"),
  },
  "upstream:20261025000100_repo_identity.sql": {
    evidence: "table sessions.repos",
    sql: relation("sessions.repos"),
  },
  "upstream:20261025000200_scrub_quarantine.sql": {
    evidence: "function sessions.session_index_scrub_sticky",
    sql: fn("sessions", "session_index_scrub_sticky"),
  },
  "upstream:20261025000300_upsert_keep_on_null.sql": {
    evidence:
      "replacement: sessions.upsert_session_index keeps stored values on NULL (its body has coalesce(excluded.title, s.title))",
    sql: `SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = 'sessions' AND p.proname = 'upsert_session_index'
              AND p.prosrc LIKE '%coalesce(excluded.title, s.title)%') AS applied`,
  },
  "upstream:20261025000600_pipeline_queue.sql": {
    evidence: "table sessions.pipeline_jobs",
    sql: relation("sessions.pipeline_jobs"),
  },
  "upstream:20261030000000_relayhistory_machines_compat.sql": {
    evidence: "ALTER-only: column sessions.machines.cursors_json",
    sql: column("sessions.machines", "cursors_json"),
  },
  "upstream:20261030010000_session_directory.sql": {
    evidence: "table sessions.session_directory",
    sql: relation("sessions.session_directory"),
  },
  "upstream:20261030020000_session_directory_short_summary.sql": {
    evidence: "column sessions.session_directory.short_summary",
    sql: column("sessions.session_directory", "short_summary"),
  },
  "upstream:20261031000000_migration_assertion_ledger.sql": {
    evidence: "table sessions.migration_assertion_uses",
    sql: relation("sessions.migration_assertion_uses"),
  },
  "upstream:20261031000100_manifest_readiness.sql": {
    evidence: "table sessions.manifest_readiness",
    sql: relation("sessions.manifest_readiness"),
  },
  "upstream:20261031001000_session_directory_reads_expand.sql": {
    evidence: "table sessions.session_directory_resurrection_fences",
    sql: relation("sessions.session_directory_resurrection_fences"),
  },
  "upstream:20261101050000_session_directory_list.sql": {
    evidence: "table sessions.session_directory_agents",
    sql: relation("sessions.session_directory_agents"),
  },
  "upstream:20261104020000_auth_sessions.sql": {
    evidence: "table sessions.auth_sessions",
    sql: relation("sessions.auth_sessions"),
  },
  "upstream:20261101000000_migration_ingest_audit_base_read.sql": {
    evidence: "table sessions.migration_base_read_uses",
    sql: relation("sessions.migration_base_read_uses"),
  },
  "upstream:20261104020100_auth_session_verify.sql": {
    evidence: "table sessions.auth_token_verifier_policy",
    sql: relation("sessions.auth_token_verifier_policy"),
  },
  "upstream:20261101000200_claimless_window_activations.sql": {
    evidence: "table sessions.claimless_window_activations",
    sql: relation("sessions.claimless_window_activations"),
  },
  "upstream:20261102000000_session_briefs.sql": {
    evidence: "table sessions.session_briefs",
    sql: relation("sessions.session_briefs"),
  },
  "upstream:20261102010000_session_directory_canonical_ids.sql": {
    evidence: "ALTER-only: column sessions.session_index.canonical_session_id",
    sql: column("sessions.session_index", "canonical_session_id"),
  },
  "upstream:20261104022000_session_ingest_ledger.sql": {
    evidence: "table sessions.ingest_batches",
    sql: relation("sessions.ingest_batches"),
  },
  "upstream:20261102020000_session_brief_state.sql": {
    evidence: "ALTER-only: column sessions.session_briefs.state (session_brief replaced to return it)",
    sql: column("sessions.session_briefs", "state"),
  },
  "upstream:20261104021000_session_directory_event_metadata.sql": {
    evidence: "table sessions.session_directory_event_times",
    sql: relation("sessions.session_directory_event_times"),
  },
  "upstream:20261104030000_ingest_fence_ownership.sql": {
    evidence: "table sessions.ingest_session_ownership",
    sql: relation("sessions.ingest_session_ownership"),
  },
  "upstream:20261104040000_ingest_s3_proof_seed.sql": {evidence:"table sessions.ingest_seed_captures",sql:relation("sessions.ingest_seed_captures")},
  "upstream:20261104050000_buffered_upload_receipts.sql": {
    evidence: "table sessions.ingest_stage_intents",
    sql: relation("sessions.ingest_stage_intents"),
  },
  "upstream:20261105033000_canonical_project_events.sql": { evidence: "table sessions.canonical_project_events", sql: relation("sessions.canonical_project_events") },
  "upstream:20261105045000_digest_narrative_cache.sql": { evidence: "table sessions.daily_digest_narratives", sql: relation("sessions.daily_digest_narratives") },
  "upstream:20261105045040_selfhost_output_facts.sql": { evidence: "table sessions.session_output_facts", sql: relation("sessions.session_output_facts") },
  "upstream:20261105046010_session_directory_read_api_query.sql": { evidence: "function sessions.query_session_directory_for", sql: fn("sessions", "query_session_directory_for") },
  [COORDINATION_FACT_READERS_STEP]: {
    evidence: "functions sessions.coordination_write_facts_for and sessions.coordination_output_facts_for",
    sql: "SELECT to_regprocedure('sessions.coordination_write_facts_for(text,timestamptz,timestamptz,text,integer)') IS NOT NULL AND to_regprocedure('sessions.coordination_output_facts_for(text,timestamptz,timestamptz,text,integer)') IS NOT NULL AS applied",
  },
  "upstream:20261105056000_session_summary_activity.sql": { evidence: "function sessions.session_summary_activity_for", sql: "SELECT to_regprocedure('sessions.session_summary_activity_for(text,timestamptz,timestamptz)') IS NOT NULL AS applied" },
  "upstream:20261105057010_upload_consent.sql": {
    evidence: "function sessions.upload_consent_apply_v1 and table sessions.upload_consent_holds",
    sql: "SELECT to_regprocedure('sessions.upload_consent_apply_v1(text,text,text,jsonb,boolean,bigint)') IS NOT NULL AND to_regclass('sessions.upload_consent_holds') IS NOT NULL AS applied",
  },
  "upstream:20261105057030_selfhost_erase_directory_membership.sql": {
    evidence: "replacement: ingest_selfhost_set_session_uploads deletes the erased copy's directory membership rows",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_selfhost_set_session_uploads(jsonb)') AND prosecdef AND prosrc LIKE '%DELETE FROM sessions.session_directory_machines%') AS applied",
  },
  "upstream:20261105047030_frozen_copy_progress.sql": {
    evidence: "table sessions.__96bulls_frozen_copy_progress and trigger ingest_privacy_authority_guard on sessions.ingest_frozen_source_receipts",
    sql: "SELECT to_regclass('sessions.__96bulls_frozen_copy_progress') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_catalog.pg_trigger WHERE tgrelid=to_regclass('sessions.ingest_frozen_source_receipts') AND tgname='ingest_privacy_authority_guard' AND NOT tgisinternal) AS applied",
  },
  // Adoptable step: an unledgered "applied" here is accepted when every declared index is adoptable.
  [OPERATOR_USER_ERASE_INDEXES_STEP]: {
    evidence: "the sixteen operator-user-erase support indexes, exact definition, valid and ready",
    sql: adoptableIndexesSentinel(OPERATOR_USER_ERASE_INDEXES_STEP),
  },
  "upstream:20261105058010_operator_user_erase.sql": {
    evidence: "table sessions.operator_user_erasures and the erase check in sessions.ingest_lock_fences (operator per-user erase)",
    sql: "SELECT to_regclass('sessions.operator_user_erasures') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_lock_fences(text,text,text)') AND NOT prosecdef AND prosrc LIKE '%operator_user_erasures%') AS applied",
  },
  "upstream:20261105059000_ingest_publication_gcs_provider.sql": {
    // Prefix match: 174326 extends the same predicate to NOT IN('s3','gcs','azure'), which still contains 059000's gcs
    // admission; bodies before 059000 never contain the prefix. After 174328 prepare is a wrapper and the predicate is in
    // sessions.ingest_publication_prepare_images.
    evidence: "replacement: ingest_publication_prepare and ingest_publication_publish admit storage provider gcs",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid IN (to_regprocedure('sessions.ingest_publication_prepare(jsonb)'),to_regprocedure('sessions.ingest_publication_prepare_images(jsonb,text)')) AND prosecdef AND prosrc LIKE '%NOT IN(''s3'',''gcs''%') AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_publication_publish(jsonb)') AND prosecdef AND prosrc LIKE '%NOT IN(''s3'',''gcs''%') AS applied",
  },
  "upstream:20261105062000_coordination_advisories.sql": {
    evidence: "function sessions.coordination_advisories_upsert_v1 and table sessions.coordination_advisories",
    sql: "SELECT to_regprocedure('sessions.coordination_advisories_upsert_v1(text,text,jsonb)') IS NOT NULL AND to_regclass('sessions.coordination_advisories') IS NOT NULL AS applied",
  },
  "upstream:20261105062010_ingest_origin_claim_fence.sql": {
    evidence: "table sessions.ingest_origin_claim_marks, the origin-scoped buffered entry points and the mark check in sessions.ingest_lock_fences",
    sql: "SELECT to_regclass('sessions.ingest_origin_claim_marks') IS NOT NULL AND to_regprocedure('sessions.ingest_origin_claim_buffered_batch(jsonb)') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_lock_fences(text,text,text)') AND NOT prosecdef AND prosrc LIKE '%ingest_origin_claim_marks%') AS applied",
  },
  "upstream:20261105062020_turns_forward_gates.sql": {
    evidence: "table sessions.turn_session_fences and turns capability/registration RPCs",
    sql: "SELECT to_regclass('sessions.turn_session_fences') IS NOT NULL AND to_regprocedure('sessions.ingest_turn_capability(jsonb)') IS NOT NULL AND to_regprocedure('sessions.ingest_turn_register(jsonb)') IS NOT NULL AS applied",
  },
  "upstream:20261105062040_summary_regeneration.sql": {
    evidence:
      "functions sessions.summary_regeneration_audit_purge_v1 and sessions.summary_regeneration_audit_append_v1, table sessions.summary_regeneration_audit, and the five session_briefs coverage/retry columns",
    sql: `SELECT to_regprocedure('sessions.summary_regeneration_audit_purge_v1(integer)') IS NOT NULL
         AND to_regprocedure('sessions.summary_regeneration_audit_append_v1(jsonb)') IS NOT NULL
         AND to_regclass('sessions.summary_regeneration_audit') IS NOT NULL
         AND (SELECT count(*) FROM pg_attribute
               WHERE attrelid = to_regclass('sessions.session_briefs') AND NOT attisdropped
                 AND attname IN ('covered_turns', 'retry_attempts', 'next_retry_at', 'config_hash', 'pipeline_version')) = 5 AS applied`,
  },
  "upstream:20261105062050_read_api_token_reader_kind.sql": {
    evidence: "column sessions.read_api_tokens.reader_kind and function sessions.read_api_token_issue_v2",
    sql: "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('sessions.read_api_tokens') AND attname = 'reader_kind' AND NOT attisdropped) AND to_regprocedure('sessions.read_api_token_issue_v2(text,text,text,text,text,text,text,text,timestamptz,text,timestamptz,text,timestamptz,text)') IS NOT NULL AS applied",
  },
  "upstream:20261105062060_turns_selection_origin_guard.sql": {
    evidence: "public selection rejects the reserved turns origin; owner-only helper preserves internal erasure",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_set_session_uploads(jsonb)') AND prosecdef AND prosrc LIKE '%turns origin is reserved%') AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_set_session_uploads_internal(jsonb)') AND prosecdef) AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_selfhost_set_session_uploads(jsonb)') AND prosecdef AND prosrc LIKE '%ingest_set_session_uploads_internal%') AS applied",
  },
  "upstream:20261105062080_memory_documents.sql": {
    evidence: "tables sessions.relayfacts_v1 and sessions.relayfacts_evidence_v1 and function sessions.relayfacts_insert_v1",
    sql: "SELECT to_regclass('sessions.relayfacts_v1') IS NOT NULL AND to_regclass('sessions.relayfacts_evidence_v1') IS NOT NULL AND to_regprocedure('sessions.relayfacts_insert_v1(text,text,jsonb)') IS NOT NULL AS applied",
  },
  "upstream:20261105062090_relayfacts_erase.sql": {
    evidence: "function sessions.relayfacts_evidence_erase_session_v1 and trigger relayfacts_evidence_fence_guard on sessions.relayfacts_evidence_v1",
    sql: "SELECT to_regprocedure('sessions.relayfacts_evidence_erase_session_v1(text,text,text,text,uuid)') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('sessions.relayfacts_evidence_v1') AND tgname='relayfacts_evidence_fence_guard' AND NOT tgisinternal) AS applied",
  },
  "upstream:20261105062100_relayfacts_user_erase.sql": {
    evidence: "function sessions.relayfacts_user_erase_v1, table sessions.relayfacts_erasure_fences and triggers relayfacts_user_erase_guard, relayfacts_user_erase_lock_evidence and relayfacts_user_erase_lock_records",
    sql: "SELECT to_regprocedure('sessions.relayfacts_user_erase_v1(text,text,text,text)') IS NOT NULL AND to_regclass('sessions.relayfacts_erasure_fences') IS NOT NULL AND (SELECT count(*) FROM pg_trigger WHERE NOT tgisinternal AND ((tgrelid=to_regclass('sessions.relayfacts_evidence_v1') AND tgname IN ('relayfacts_user_erase_guard','relayfacts_user_erase_lock_evidence')) OR (tgrelid=to_regclass('sessions.relayfacts_v1') AND tgname='relayfacts_user_erase_lock_records')))=3 AS applied",
  },
  "upstream:20261105062110_search_reconcile_staging.sql": {
    evidence: "tables sessions.search_reconcile_runs_v1 and sessions.search_reconcile_stage_v1 and function sessions.search_reconcile_claim_v1",
    sql: "SELECT to_regclass('sessions.search_reconcile_runs_v1') IS NOT NULL AND to_regclass('sessions.search_reconcile_stage_v1') IS NOT NULL AND to_regprocedure('sessions.search_reconcile_claim_v1(text,text,text,text,text,bigint,text,integer)') IS NOT NULL AS applied",
  },
  "upstream:20261105062120_analysis_org_s3_cutover.sql": {
    evidence: "table sessions.org_s3_cutover and function sessions.session_analysis_cutover_free",
    sql: "SELECT to_regclass('sessions.org_s3_cutover') IS NOT NULL AND to_regprocedure('sessions.session_analysis_cutover_free(text,text,text,text,timestamptz)') IS NOT NULL AS applied",
  },
  "upstream:20261105062130_analysis_cutover_source_revision.sql": {
    evidence: "function sessions.session_analysis_source_revision binds the org S3 cutover (org_s3_cutover_v1)",
    sql: "SELECT coalesce((SELECT position('org_s3_cutover_v1' IN prosrc) > 0 FROM pg_proc WHERE oid = to_regprocedure('sessions.session_analysis_source_revision(text,text,text)')), false) AS applied",
  },
  "upstream:20261105062140_staged_output_facts.sql": {
    evidence: "table sessions.staged_facts_v1 and function sessions.staged_facts_reconcile_v1",
    sql: "SELECT to_regclass('sessions.staged_facts_v1') IS NOT NULL AND to_regprocedure('sessions.staged_facts_reconcile_v1(bigint,uuid,text,text,text,text[],text,boolean,bigint)') IS NOT NULL AS applied",
  },
  "upstream:20261105062150_relayfacts_claims.sql": {
    evidence: "tables sessions.relayfacts_claims_v1 and sessions.relayfacts_claim_evidence_v1 and function sessions.relayfacts_claims_insert_v1",
    sql: "SELECT to_regclass('sessions.relayfacts_claims_v1') IS NOT NULL AND to_regclass('sessions.relayfacts_claim_evidence_v1') IS NOT NULL AND to_regprocedure('sessions.relayfacts_claims_insert_v1(text,text,jsonb)') IS NOT NULL AS applied",
  },
  "upstream:20261105062160_session_intel_controls.sql": {
    evidence: "table sessions.session_intel_controls and function sessions.session_intel_controls_v1",
    sql: "SELECT to_regclass('sessions.session_intel_controls') IS NOT NULL AND to_regprocedure('sessions.session_intel_controls_v1(text,text)') IS NOT NULL AS applied",
  },
  "upstream:20261105062170_session_intel_workspace.sql": {
    evidence: "functions sessions.session_intel_workspace_alerts_v1 and sessions.session_intel_workspace_claims_v1",
    sql: "SELECT to_regprocedure('sessions.session_intel_workspace_alerts_v1(text,text,integer)') IS NOT NULL AND to_regprocedure('sessions.session_intel_workspace_claims_v1(text,text,text[],integer)') IS NOT NULL AS applied",
  },
  "upstream:20261105062180_claims_scheduler.sql": {
    evidence: "table sessions.session_analysis_schedule_ledger_v1 and functions sessions.session_analysis_schedule_v1 and sessions.session_analysis_schedule_job_v1",
    sql: "SELECT to_regclass('sessions.session_analysis_schedule_ledger_v1') IS NOT NULL AND to_regprocedure('sessions.session_analysis_schedule_v1(text,text,text,integer,integer,integer,bigint,bigint)') IS NOT NULL AND to_regprocedure('sessions.session_analysis_schedule_job_v1(uuid)') IS NOT NULL AS applied",
  },
  "upstream:20261105062190_coordination_advisories_pending_priority.sql": {
    evidence: "function sessions.coordination_advisories_pending_for_v2",
    sql: "SELECT to_regprocedure('sessions.coordination_advisories_pending_for_v2(text,text,text,text,integer)') IS NOT NULL AS applied",
  },
  "upstream:20261105062200_session_directory_list_readiness.sql": {
    evidence: "functions sessions.list_session_directory_readiness_for and sessions.query_session_directory_readiness_for",
    sql: "SELECT to_regprocedure('sessions.list_session_directory_readiness_for(text,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text[],text[],timestamp with time zone,text,text,integer,boolean)') IS NOT NULL AND to_regprocedure('sessions.query_session_directory_readiness_for(text,text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],text[],boolean,text[],text[],text,text[],text,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,timestamp with time zone,text,text,integer,boolean)') IS NOT NULL AS applied",
  },
  "upstream:20261105062210_lazy_ack_t2.sql": {
    evidence: "column sessions.lazy_ack_t2_mode.gate and the T2 staged ACK that reads the gate row",
    sql: "SELECT to_regclass('sessions.lazy_ack_t2_mode') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.lazy_ack_t2_mode') AND attname='gate' AND NOT attisdropped) AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_lazy_ack_batch(jsonb)') AND NOT prosecdef AND prosrc LIKE '%FROM sessions.lazy_ack_t2_mode m WHERE m.singleton FOR SHARE;%' AND prosrc LIKE '%WHERE singleton FOR NO KEY UPDATE;%') AS applied",
  },
  "upstream:20261105062220_coordination_advisories_incarnation.sql": {
    evidence: "column sessions.coordination_advisories.incarnation and functions sessions.coordination_advisories_upsert_v2, _ack_v2 and _pending_for_v3",
    sql: "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('sessions.coordination_advisories') AND attname = 'incarnation' AND NOT attisdropped) AND to_regprocedure('sessions.coordination_advisories_upsert_v2(text,text,jsonb)') IS NOT NULL AND to_regprocedure('sessions.coordination_advisories_ack_v2(text,text,text,text,text,uuid)') IS NOT NULL AND to_regprocedure('sessions.coordination_advisories_pending_for_v3(text,text,text,text,integer)') IS NOT NULL AS applied",
  },
  "96bulls:0001_96bulls_observability.sql": {
    evidence: "column sessions.pipeline_jobs.traceparent",
    sql: column("sessions.pipeline_jobs", "traceparent"),
  },
  "96bulls:0002_session_ext_and_summaries.sql": {
    evidence: "table sessions.session_index_ext",
    sql: relation("sessions.session_index_ext"),
  },
  "96bulls:0003_fanout_ledger.sql": {
    evidence: "ALTER-only: column sessions.session_index_ext.fanout_revision",
    sql: column("sessions.session_index_ext", "fanout_revision"),
  },
  "96bulls:0004_summary_pointers.sql": {
    evidence:
      "DELETE + ALTER: column sessions.session_summaries.object_key (summary dropped)",
    sql: column("sessions.session_summaries", "object_key"),
  },
  "upstream:20261105044090_claim_sessions_reader.sql": {
    evidence: "ALTER + replacement: column sessions.ingest_claim_sessions_policy.read_enabled (the claim-sessions reader switch)",
    sql: column("sessions.ingest_claim_sessions_policy", "read_enabled"),
  },
  "upstream:20261105044080_ingest_claim_sessions.sql": {
    evidence: "table sessions.ingest_claim_sessions",
    sql: relation("sessions.ingest_claim_sessions"),
  },
  "upstream:20261105044070_selfhost_erase_search_text_rebuild.sql": {
    evidence: "replacement: ingest_selfhost_set_session_uploads and ingest_publication_retire_fence rebuild search_text without the summary when they clear it",
    sql: "SELECT (SELECT count(*) FROM pg_proc WHERE oid IN(to_regprocedure('sessions.ingest_selfhost_set_session_uploads(jsonb)'),to_regprocedure('sessions.ingest_publication_retire_fence()')) AND prosecdef AND prosrc LIKE '%session_directory_search_text(%')=2 AS applied",
  },
  "upstream:20261105044050_selfhost_erase_short_summary_provenance.sql": {
    evidence: "replacement: ingest_selfhost_set_session_uploads and ingest_publication_retire_fence clear the short_summary provenance columns with short_summary",
    sql: "SELECT (SELECT count(*) FROM pg_proc WHERE oid IN(to_regprocedure('sessions.ingest_selfhost_set_session_uploads(jsonb)'),to_regprocedure('sessions.ingest_publication_retire_fence()')) AND prosecdef AND prosrc LIKE '%short_summary_generated_at=NULL%')=2 AS applied",
  },
  "upstream:20261105044010_selfhost_erase_lock_fences.sql": {
    evidence: "replacement: ingest_selfhost_set_session_uploads takes the user's fence lock before reading ownership",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_selfhost_set_session_uploads(jsonb)') AND prosecdef AND prosrc LIKE '%ingest_lock_fences(v_org,v_ws,v_user)%') AS applied",
  },
  "upstream:20261105043910_selfhost_session_selection_erase.sql": {
    evidence: "CREATE FUNCTION: sessions.ingest_selfhost_set_session_uploads(jsonb) (self-host per-session erase)",
    sql: "SELECT to_regprocedure('sessions.ingest_selfhost_set_session_uploads(jsonb)') IS NOT NULL AS applied",
  },
  "upstream:20261105043900_session_consumer_function_grants.sql": {
    // Narrowed to the twelve named functions when 045040 granted search_consumer_runtime four
    // more EXECUTEs: an unnamed count would turn false on every later step.
    evidence: "twelve search_consumer_runtime EXECUTEs (composed writer path)",
    // The named list also leaves out session_directory_project_text (045030's grant), so the count stays
    // exactly twelve whether or not 045030 or 045040 has run.
    sql: "SELECT count(*) = 12 AS applied FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace, aclexplode(p.proacl) a JOIN pg_roles r ON r.oid = a.grantee WHERE n.nspname = 'sessions' AND r.rolname = 'search_consumer_runtime' AND a.privilege_type = 'EXECUTE' AND p.proname IN ('upsert_session_index', 'session_index_batch', 'session_publication_is_managed', 'session_publication_lock', 'applied_repo_evidence', 'canonical_remote', 'clean_root_commit', 'lock_repo_catalog', 'resolve_repo', 'repo_live', 'legacy_remote', 'session_directory_search_text')",
  },
  "upstream:20261105045030_session_consumer_project_text_grant.sql": {
    evidence: "search_consumer_runtime EXECUTE on sessions.session_directory_project_text (project-text index expression)",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc p, aclexplode(p.proacl) a JOIN pg_roles r ON r.oid = a.grantee WHERE p.oid = to_regprocedure('sessions.session_directory_project_text(text,text,text)') AND r.rolname = 'search_consumer_runtime' AND a.privilege_type = 'EXECUTE') AS applied",
  },
  "upstream:20261105044000_read_api_tokens.sql": {
    evidence: "table sessions.read_api_tokens",
    sql: relation("sessions.read_api_tokens"),
  },
  "upstream:20261105047010_buffered_exact_session_stages.sql": {
    evidence: "new exact-session stage RPC (047010)",
    sql: fn("sessions", "buffered_session_stages_for_target"),
  },
  "upstream:20261105047020_buffered_session_stages_paged.sql": {
    evidence: "new paged exact-session stage RPC (047020)",
    sql: fn("sessions", "buffered_session_stages_for_target_paged"),
  },
  "upstream:20261105046000_analysis_jobs.sql": { evidence: "table sessions.session_analysis_jobs_v2", sql: relation("sessions.session_analysis_jobs_v2") },
  // Adoptable step: an unledgered "applied" here is accepted when every declared index is adoptable.
  [CLAIM_BOOTSTRAP_ORG_INDEXES_STEP]: {
    evidence: "the eight claim-bootstrap <table>_org_id_idx indexes, exact definition, valid and ready",
    sql: adoptableIndexesSentinel(CLAIM_BOOTSTRAP_ORG_INDEXES_STEP),
  },
  // Adoptable index + replacement: the sentinel is the replaced bodies only (never overridden), so an
  // operator-built GIN alone is adopted while an unledgered apply of the readers is still caught.
  [BUFFERED_STAGES_SESSION_FIRST_STEP]: {
    evidence: "replacement: buffered_sessions_for and buffered_session_stages_for count duplicate ordinals with a window (044040, session-first detail)",
    sql: "SELECT count(*)=2 AS applied FROM pg_proc WHERE oid IN(to_regprocedure('sessions.buffered_sessions_for(text,timestamp with time zone,text,text,integer,text,text,text,text,text,boolean,text)'),to_regprocedure('sessions.buffered_session_stages_for(text,text,text,text,text,text,text,text,boolean,text)')) AND prosecdef AND prosrc LIKE '%count(*) OVER (PARTITION BY rc.stage_token, rc.ord)%'",
  },
  "upstream:20261105050000_operator_session_erase.sql": {
    evidence: "table sessions.session_erasure_receipts (operator per-session erase)",
    sql: relation("sessions.session_erasure_receipts"),
  },
  "upstream:20261105050010_operator_session_erase_fence_check.sql": {
    evidence: "trigger ingest_erase_fence_index_guard on sessions.session_index; claim/commit call ingest_erase_fence_extend",
    sql: "SELECT to_regprocedure('sessions.ingest_erase_fence_extend(text,text,text,text,jsonb)') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('sessions.session_index') AND tgname='ingest_erase_fence_index_guard') AS applied",
  },
  "upstream:20261105057000_session_directory_users_aggregate.sql": {
    evidence: "function sessions.session_directory_users_for",
    sql: "SELECT to_regprocedure('sessions.session_directory_users_for(text,timestamptz,timestamptz,integer)') IS NOT NULL AS applied",
  },
  "upstream:20261105062030_legacy_export_scope_authority.sql": {
    evidence: "tables sessions.legacy_export_scope_authority/readiness and their register/readiness/heartbeat/page/still-fenced RPCs",
    sql: "SELECT to_regclass('sessions.legacy_export_scope_authority') IS NOT NULL AND to_regclass('sessions.legacy_export_privacy_eraser_readiness') IS NOT NULL AND to_regprocedure('sessions.ingest_legacy_export_scope_authority_register(jsonb)') IS NOT NULL AND to_regprocedure('sessions.legacy_export_privacy_authority_ready()') IS NOT NULL AND to_regprocedure('sessions.legacy_export_privacy_eraser_heartbeat()') IS NOT NULL AND to_regprocedure('sessions.legacy_export_privacy_eraser_page(jsonb)') IS NOT NULL AND to_regprocedure('sessions.legacy_export_privacy_eraser_still_fenced(jsonb)') IS NOT NULL AS applied",
  },
  "upstream:20261105062300_search_index_stage.sql": {
    evidence: "table sessions.search_catchup_cursor and function sessions.archive_search_stage_v1() (the search-index stage)",
    sql: "SELECT to_regclass('sessions.search_catchup_cursor') IS NOT NULL AND to_regprocedure('sessions.archive_search_stage_v1()') IS NOT NULL AS applied",
  },
  "upstream:20261105062320_ingest_org_admission_fences.sql": {
    evidence: "function sessions.ingest_org_admission_hold_check(text,text) and the batch backstop trigger on sessions.ingest_batches (the per-org admission hold)",
    sql: "SELECT to_regprocedure('sessions.ingest_org_admission_hold_check(text,text)') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('sessions.ingest_batches') AND tgname='ingest_org_admission_hold_batch_backstop' AND NOT tgisinternal) AS applied",
  },
  "upstream:20261105062330_buffered_search_feed_custom_plans.sql": {
    evidence: "replacement: buffered_search_feed_stage and ingest_buffer_gc_ordinals carry plan_cache_mode=force_custom_plan",
    sql: "SELECT count(*)=2 AS applied FROM pg_proc WHERE oid IN(to_regprocedure('sessions.buffered_search_feed_stage(jsonb)'),to_regprocedure('sessions.ingest_buffer_gc_ordinals(uuid)')) AND 'plan_cache_mode=force_custom_plan'=ANY(proconfig)",
  },
  "upstream:20261105062340_ingest_org_erasure_history.sql": {
    evidence: "function sessions.ingest_org_erasure_history_bind(text,uuid,text,bigint,text) and the recorder trigger on sessions.upload_deletions (the per-org erasure history)",
    sql: "SELECT to_regprocedure('sessions.ingest_org_erasure_history_bind(text,uuid,text,bigint,text)') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('sessions.upload_deletions') AND tgname='ingest_org_erasure_history_record' AND NOT tgisinternal) AS applied",
  },
  "upstream:20261105062350_buffered_search_feed_page_keyset.sql": {
    evidence: "replacement: buffered_search_feed_page's keyset is one row comparison, with plan_cache_mode=force_custom_plan",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.buffered_search_feed_page(jsonb)') AND prosecdef AND prosrc LIKE '%coalesce(c.after_created_at,c.since-interval%' AND 'plan_cache_mode=force_custom_plan'=ANY(proconfig)) AS applied",
  },
  "upstream:20261204201052_transcript_search_relevance.sql": {
    evidence: "transcript relevance migration marker on the vector function",
    sql: "SELECT coalesce(obj_description(to_regprocedure('search_index.transcript_search_vector_v1(text,text,text,text[],text[])'), 'pg_proc') = 'Transcript relevance migration 20261204201052', false) AS applied",
  },
  "upstream:20261205000000_buffered_gc_native_key_lookup.sql": {
    evidence: "GC and both owner-buffered readers carry the exact native-key lookup bodies",
    sql: "SELECT count(*)=3 AS applied FROM (VALUES ('sessions.ingest_buffer_gc_ordinals(uuid)','9f4f8d5c73871b649f4dedc7f8bd3910b434d704539476ebe09ed119e8e756bc'),('sessions.buffered_sessions_for(text,timestamptz,text,text,integer,text,text,text,text,text,boolean,text)','d80d153f4960ef8c2fce68262fc3ee0bb93c7942c33d5049633bf931babb7ecd'),('sessions.buffered_session_stages_for(text,text,text,text,text,text,text,text,boolean,text)','ef33776e188c39394894247ffdf23db3fc9f6ac03c63300950d10fc973ce22c9')) v(sig,sha) JOIN pg_proc p ON p.oid=to_regprocedure(v.sig) WHERE encode(sha256(convert_to(p.prosrc,'UTF8')),'hex')=v.sha",
  },
  "upstream:20261205174326_ingest_publication_azure_provider.sql": {
    evidence: "replacement: ingest_publication_prepare and ingest_publication_publish admit storage provider 'azure' (s3/gcs/azure; NULL and others refused)",
    // After 174328 prepare is a wrapper over sessions.ingest_publication_prepare_images, which carries the predicate.
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_publication_publish(jsonb)') AND prosecdef AND prosrc LIKE '%NOT IN(''s3'',''gcs'',''azure'')%') AND EXISTS(SELECT 1 FROM pg_proc WHERE oid IN (to_regprocedure('sessions.ingest_publication_prepare(jsonb)'),to_regprocedure('sessions.ingest_publication_prepare_images(jsonb,text)')) AND prosecdef AND prosrc LIKE '%NOT IN(''s3'',''gcs'',''azure'')%') AS applied",
  },
  "upstream:20261205174327_operator_azure_namespace.sql": {
    evidence: "nullable namespace columns, distinct qualified Azure begin, and the enabled locator-retention trigger",
    sql: "SELECT (SELECT count(*) FROM pg_attribute WHERE attrelid IN(to_regclass('sessions.session_index'),to_regclass('sessions.session_erasure_runs')) AND attname='storage_namespace_sha256' AND atttypid='text'::regtype AND NOT attnotnull AND NOT atthasdef AND NOT attisdropped)=2 AND to_regprocedure('sessions.ingest_operator_runtime_begin_azure(text,text,text,text,text,text,text,text,text,text,text)') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('sessions.session_index') AND tgname='session_index_namespace_changed' AND tgenabled='O' AND NOT tgisinternal) AS applied",
  },
  "upstream:20261205174328_publication_azure_namespace.sql": {
    evidence: "prepare_azure, the namespace-bound image column, the move-ticket table and publish's qualified Azure upsert",
    sql: "SELECT to_regprocedure('sessions.ingest_publication_prepare_azure(jsonb,text)') IS NOT NULL AND to_regclass('sessions.session_index_namespace_moves') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.ingest_publication_images') AND attname='target_namespace_sha256' AND NOT attisdropped) AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_publication_publish(jsonb)') AND prosecdef AND prosrc LIKE '%upsert_session_index_azure(jsonb_build_array(v_row),i.target_namespace_sha256)%') AS applied",
  },
  "upstream:20261205174329_publication_gc_origin.sql": {
    evidence: "immutable generation-origin table and trigger, and all six origin-qualified publication/GC registration entry points",
    sql: "SELECT to_regclass('sessions.ingest_publication_generation_origins') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass('sessions.ingest_publication_generation_origins') AND tgname='ingest_publication_origin_immutable' AND tgenabled='O' AND NOT tgisinternal) AND to_regprocedure('sessions.ingest_publication_claim_origin(jsonb,text,text)') IS NOT NULL AND to_regprocedure('sessions.ingest_publication_prepare_origin(jsonb,text,text)') IS NOT NULL AND to_regprocedure('sessions.ingest_publication_register_objects_origin(jsonb,text,text)') IS NOT NULL AND to_regprocedure('sessions.ingest_publication_gc_claim_origin(jsonb,text,text)') IS NOT NULL AND to_regprocedure('sessions.ingest_publication_gc_finish_origin(jsonb,text,text)') IS NOT NULL AND to_regprocedure('sessions.session_publication_register_object_origin(jsonb,text,text)') IS NOT NULL AS applied",
  },
  "upstream:20261205174330_publication_azure_gc.sql": {
    evidence: "both origin-bound publication GC entry points present without the Azure refusal (Azure GC qualified on the stored origin)",
    sql: "SELECT (SELECT count(*) FROM pg_proc WHERE oid IN(to_regprocedure('sessions.ingest_publication_gc_claim_origin(jsonb,text,text)'),to_regprocedure('sessions.ingest_publication_gc_finish_origin(jsonb,text,text)')) AND prosecdef AND prosrc NOT LIKE '%Azure GC is not qualified%')=2 AS applied",
  },
  "upstream:20261206194818_coordination_advisor_dirty_workspaces.sql": {
    evidence: "coordination advisor workspace queue, claim and expiry indexes, and queue functions",
    sql: "SELECT to_regclass('sessions.coordination_advisor_dirty_workspaces') IS NOT NULL AND to_regclass('sessions.coordination_advisor_dirty_order_idx') IS NOT NULL AND to_regclass('sessions.coordination_advisor_dirty_workspace_order_idx') IS NOT NULL AND to_regclass('sessions.coordination_advisor_dirty_expiry_idx') IS NOT NULL AND to_regprocedure('sessions.coordination_advisor_dirty_mark_v1(text,text)') IS NOT NULL AND to_regprocedure('sessions.coordination_advisor_dirty_claim_v1(text[],integer)') IS NOT NULL AND to_regprocedure('sessions.coordination_advisor_dirty_finish_v1(text,text,uuid,uuid,boolean)') IS NOT NULL AND to_regprocedure('sessions.coordination_advisor_dirty_backstop_v1(text[],text,text,integer)') IS NOT NULL AS applied",
  },
  "upstream:20261206200000_ingest_bookkeeping_cleanup_pages.sql": {
    evidence: "owner-only Phase B page functions and the Phase A retirement barrier",
    sql: "SELECT count(*)=3 AS applied FROM pg_proc WHERE oid IN(to_regprocedure('sessions.ingest_bookkeeping_cleanup_decisions(jsonb)'),to_regprocedure('sessions.ingest_bookkeeping_cleanup_seats(jsonb)'),to_regprocedure('sessions.ingest_bookkeeping_cleanup_custody(jsonb)')) AND prosecdef AND 'lock_timeout=100ms'=ANY(proconfig)",
  },
  "upstream:20261206210000_work_groups.sql": {
    evidence: "table sessions.work_group_snapshots and function sessions.work_groups_page_v1",
    sql: "SELECT to_regclass('sessions.work_group_snapshots') IS NOT NULL AND to_regprocedure('sessions.work_groups_page_v1(text,text,text,text,text,integer)') IS NOT NULL AS applied",
  },
  "upstream:20261206211000_work_group_agent_identity.sql": {
    evidence: "column sessions.session_directory_agents.registration_ref and identity-bearing work_groups_spawn_rows_v1",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_directory_agents') AND attname='registration_ref' AND NOT attisdropped) AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.work_groups_spawn_rows_v1(text,text,integer)') AND prosrc LIKE '%pa.registration_ref%') AS applied",
  },
  "upstream:20261206212000_work_group_task_titles.sql": {
    evidence: "function sessions.work_groups_task_rows_v1 with projected fact or declaration-locator evidence",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.work_groups_task_rows_v1(text,text,integer)') AND prosecdef AND (prosrc LIKE '%sessions.session_event_facts%' OR (prosrc LIKE '%task_title_event%' AND EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_directory') AND attname='task_title_event' AND NOT attisdropped)))) AS applied",
  },
  "upstream:20261206213000_session_claim_analysis_coverage.sql": {
    evidence: "source-backed relayfacts evidence coverage columns and the advisor analysis-revision reader",
    sql: "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='sessions' AND table_name='relayfacts_evidence_v1' AND column_name='coverage_source_revision') AND EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='sessions' AND table_name='relayfacts_claim_evidence_v1' AND column_name='coverage_source_revision') AND to_regprocedure('sessions.coordination_advisor_analysis_revisions_v1(text,text,jsonb)') IS NOT NULL AS applied",
  },
  "upstream:20261208000000_buffered_gc_defer_over_budget.sql": {
    evidence: "the buffered GC claim carries the exact defer-over-budget body",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.ingest_buffer_gc_claim(jsonb)') AND prosecdef AND encode(sha256(convert_to(prosrc,'UTF8')),'hex')='978dd079df1101125b64fee277671e40552797f6396d4f465c9fafae38561bfe') AS applied",
  },
  "upstream:20261208010000_work_group_hosted_evidence.sql": {
    evidence: "session-directory task declaration locators, completed spawn-evidence marker, exact bootstrap membership, and hosted task reader",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_directory') AND attname='task_title_event' AND NOT attisdropped) AND EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_directory') AND attname='work_group_spawn_evidence_version' AND NOT attisdropped) AND to_regclass('sessions.work_group_evidence_bootstrap_members') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.work_groups_task_rows_v1(text,text,integer)') AND prosrc LIKE '%task_title_event%') AS applied",
  },
  "upstream:20261208011000_work_group_evidence_catch_up.sql": {
    evidence: "bounded runtime-only work-group evidence catch-up RPC",
    sql: "SELECT to_regclass('sessions.work_group_evidence_catch_up_cursor') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.work_group_evidence_catch_up_v1(integer)') AND prosecdef AND proconfig=ARRAY['search_path=pg_catalog, pg_temp','lock_timeout=250ms','statement_timeout=15s']) AS applied",
  },
  "upstream:20261208012000_work_group_evidence_bootstrap_activation.sql": {
    evidence: "runtime catch-up heartbeat wrapper for the explicit work-group evidence bootstrap",
    sql: "SELECT to_regclass('sessions.work_group_evidence_catch_up_health') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.work_group_evidence_catch_up_run_v1(integer)') AND prosecdef AND proconfig=ARRAY['search_path=pg_catalog, pg_temp','lock_timeout=250ms']) AS applied",
  },
  "upstream:20261208030000_operator_erase_unverified_receipts.sql": {
    evidence: "the operator erase install-mode singleton, receipt verification classes and the sweep tables",
    sql: "SELECT to_regclass('sessions.operator_erase_install_mode') IS NOT NULL AND to_regclass('sessions.session_erasure_sweeps') IS NOT NULL AND EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.session_erasure_receipts') AND attname='verification_class' AND NOT attisdropped) AS applied",
  },
  "upstream:20261211001000_owner_session_erase.sql": {
    evidence: "table sessions.session_erasure_owner_bindings and the owner erase entries",
    sql: "SELECT to_regclass('sessions.session_erasure_owner_bindings') IS NOT NULL AND to_regprocedure('sessions.ingest_owner_erase_begin(text,text,text,text,text,text,text,text,text)') IS NOT NULL AND to_regprocedure('sessions.ingest_owner_erase_begin_azure(text,text,text,text,text,text,text,text,text,text)') IS NOT NULL AND to_regprocedure('sessions.ingest_owner_erase_receipt(text,text,text,text,text)') IS NOT NULL AND to_regprocedure('sessions.ingest_owner_erase_capability(boolean)') IS NOT NULL AS applied",
  },
  "upstream:20261216060000_session_share_check.sql": {
    evidence: "function sessions.session_share_check_for",
    sql: "SELECT to_regprocedure('sessions.session_share_check_for(text,text,text,timestamp with time zone)') IS NOT NULL AS applied",
  },
  "upstream:20261222010000_operator_erase_transition_reclassify.sql": {
    evidence: "the operator erase install-mode transition counts and the reclassifying worker transition",
    sql: "SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('sessions.operator_erase_install_mode') AND attname='reclassified_at_transition' AND NOT attisdropped) AND EXISTS(SELECT 1 FROM pg_proc WHERE oid=to_regprocedure('sessions.operator_erase_select_worker_transition_v1(boolean,text,text)') AND prosrc LIKE '%operator_erase_reclassify%') AS applied",
  },
  "upstream:20261223120000_session_created_v1.sql": {
    evidence: "table sessions.session_created_v1_intents and the minting entry sessions.ingest_commit_batch_session_created_v1",
    sql: "SELECT to_regclass('sessions.session_created_v1_intents') IS NOT NULL AND to_regprocedure('sessions.ingest_commit_batch_session_created_v1(jsonb)') IS NOT NULL AS applied",
  },
  "upstream:20261105062070_coordination_advisor_readers.sql": {
    evidence: "functions sessions.coordination_advisor_write_facts_v1 and sessions.coordination_advisories_recent_v1",
    sql: "SELECT to_regprocedure('sessions.coordination_advisor_write_facts_v1(text,text,timestamptz,timestamptz,text,integer)') IS NOT NULL AND to_regprocedure('sessions.coordination_advisories_recent_v1(text,text,timestamptz)') IS NOT NULL AS applied",
  },
};

/** The ALTER-only and replacement steps the CREATE inventory alone can't see. */
export const NON_CREATE_STEPS = [
  "upstream:20261222010000_operator_erase_transition_reclassify.sql",
  "upstream:20261208000000_buffered_gc_defer_over_budget.sql",
  "upstream:20261208010000_work_group_hosted_evidence.sql",
  "upstream:20261205000000_buffered_gc_native_key_lookup.sql",
  "upstream:20261105039000_buffered_gc_single_candidate.sql",
  "upstream:20261105043500_lazy_claim_clock_narrowing.sql",
  "upstream:20261105043800_lazy_ack_clock_no_key_update.sql",
  "upstream:20261025000300_upsert_keep_on_null.sql",
  "upstream:20261030000000_relayhistory_machines_compat.sql",
  "upstream:20261102010000_session_directory_canonical_ids.sql",
  "upstream:20261102020000_session_brief_state.sql",
  "96bulls:0003_fanout_ledger.sql",
  "96bulls:0004_summary_pointers.sql",
  "upstream:20261105043900_session_consumer_function_grants.sql",
  "upstream:20261105045030_session_consumer_project_text_grant.sql",
  "upstream:20261105062330_buffered_search_feed_custom_plans.sql",
] as const;
