/**
 * The migrator's read-only guards. Each runs under the migrator's advisory lock before
 * any write (before the ledger or marker tables are created, before the pending marker
 * upsert, before any step), and the runtime-role allowlist runs again after the last
 * migration, before phase 2 can mark PASS. Every refusal names each violation and writes
 * nothing.
 */
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import {
  ADOPTABLE_INDEX_STATE_SQL,
  ADOPTABLE_INDEX_STEPS,
  ADOPTABLE_INDEXES,
  type AdoptableIndex,
  type ExactBody,
  MIGRATION_SENTINELS,
  RETAINED_BY_ROLLBACK,
} from "./migration-sentinels.ts";

export interface GuardClient {
  query<R = Record<string, unknown>>(
    text: string,
    params?: unknown[],
  ): Promise<{ rows: R[] }>;
}
export interface GuardStep {
  name: string;
  path: string;
  /** A step's own sentinel (test-injected steps); otherwise MIGRATION_SENTINELS[name]. */
  sentinel?: { evidence: string; sql: string };
}

export function guardError(code: string, message: string): Error {
  return Object.assign(new Error(`96bulls: ${message}`), { code });
}

// 20261030020000's only post-release change replaces its transient role guard with
// the catalog-exact PG16+ Supabase creator-edge check. It changes no persistent
// object. Existing databases can therefore retain the one known historical ledger
// checksum while fresh databases execute and record the reviewed file below. Binding
// both hashes prevents this exception from silently covering a future edit.
export const MIGRATION_CHECKSUM_ALIASES = [
  {
    migration: "upstream:20261030020000_session_directory_short_summary.sql",
    ledger_sha:
      "c223b77e4c875cbc36499e6ca1c8e521b564ebf25facd87313b3e58335918de4",
    accepted_as_alias_of:
      "b0ddc7de8c4cff9454638c52563f37f1e1380ed577e2a7535f67ddc2c0b758ce",
  },
] as const;

// Two migrations were renamed append-only on 2026-11-03 (09666e18) to sort after the
// upstream steps that were released before them. An existing self-host HoopDb that
// applied them under their original names would otherwise stop at
// ledger_unknown_step. Each original ledger row is adopted in memory (never written) as
// its release name only when all four values match: the original name with its last
// released sha, and the release file with exactly this sha. Only adoption accepts
// `ledger_sha`: a row physically stored under the release name with the original sha is
// hand-edited history and fails closed (migration_changed), as does any other sha. Bodies are statement-for-
// statement equal apart from the provenance header, except that the original ingest
// ledger also granted the seed RPCs to bulls96_session_ingest_seeder, which
// 20261104040000_ingest_s3_proof_seed (always on this image, after both) REVOKEs ALL,
// so the end schema is identical. That REVOKE is the forward repair the ingest row
// depends on: it is adopted only while `repair` is in the plan with exactly
// `repair_sha` (ported from #396). Earlier drafts of the original file (other shas) are
// not adopted, and any future edit of a release or repair file fails closed.
// The original file bytes are pinned by the fixtures in
// __tests__/fixtures/released-migration-history/.
export const MIGRATION_RENAME_ALIASES = [
  {
    ledger_name: "upstream:20261103010000_session_directory_event_metadata.sql",
    ledger_sha:
      "fe07b2ef2b3e18634b024f35f4272bee9100ea39d0383ce33e8c6d969b77a476",
    migration: "upstream:20261104021000_session_directory_event_metadata.sql",
    accepted_as_alias_of:
      "4fb1337524c8335dd5bd507f60ea896a41a031ace0c7a2da8a8f7dedc1245e01",
  },
  {
    ledger_name: "upstream:20261102010000_session_ingest_ledger.sql",
    ledger_sha:
      "21a0be7dc69afa7d3b1d1b27e31fee9778c1a6a0c3b20246e3029fa2f1356fa6",
    migration: "upstream:20261104022000_session_ingest_ledger.sql",
    accepted_as_alias_of:
      "69f4157ea3a615344aa1b383fc6af7405c1ff9f1568e7c8ab97e58fbc78fe1b5",
    repair: "upstream:20261104040000_ingest_s3_proof_seed.sql",
    repair_sha:
      "18ea54ed1aa50e5ea44bab01a65177e2fc9c92919ac23b973f820e8af8b75b86",
  },
] as const;

// A step inserted into its lane AFTER later steps of that lane had already shipped. The
// 2026.11.1 image (source 4f32501a) recorded every upstream step through
// 20261105057010_upload_consent; 20261105047030_frozen_copy_progress was added a day later
// (d2ed4e70) and sorts before 050000, so every database that image migrated has a hole
// before steps it already recorded, and the contiguous-prefix guard refused the upgrade
// (ledger_gap). The one exception: the step may be unrecorded while later steps of its lane
// are recorded, as long as no recorded step sorts after `shipped_through` (the last step
// that shipped before it existed) and the file is exactly `sha` (the reviewed bytes, so an
// edit can't ride this). The migrator then applies it in its normal order, before the
// steps that are still pending. Safe after 050000-057010: it creates one new owner-only
// table and one statement trigger on sessions.ingest_frozen_source_receipts (010000) that
// calls sessions.ingest_privacy_authority_guard() (041000); no step after it reads,
// alters or replaces any of them. Any other gap, or this one with a later step recorded,
// still refuses. Pinned by __tests__/fixtures/released-ledgers/2026.11.1.json.
export const MIGRATION_LATE_INSERTIONS = [
  {
    migration: "upstream:20261105047030_frozen_copy_progress.sql",
    sha: "95cca210dd449c8dab40169fafdba7d0cf2d0e84d925b0d576b80cfa145e86cd",
    shipped_through: "upstream:20261105057010_upload_consent.sql",
  },
] as const;

/**
 * The late insertions this ledger may lack: unrecorded, the step file exactly the reviewed
 * sha, and nothing recorded in its lane beyond `shipped_through`. `sha` maps a step name to
 * its file's sha256.
 */
export function lateInsertionsAllowed(
  laneSteps: readonly string[],
  ledger: ReadonlyMap<string, string>,
  sha: (name: string) => string | undefined,
): Set<string> {
  const allowed = new Set<string>();
  for (const l of MIGRATION_LATE_INSERTIONS) {
    if (!laneSteps.includes(l.migration) || ledger.has(l.migration)) continue;
    if (sha(l.migration) !== l.sha) continue;
    if (laneSteps.some((n) => n > l.shipped_through && ledger.has(n))) continue;
    allowed.add(l.migration);
  }
  return allowed;
}

export type MigrationAlias = (typeof MIGRATION_CHECKSUM_ALIASES)[number];

export function migrationChecksumMatches(
  name: string,
  recorded: string,
  actual: string,
): boolean {
  return (
    recorded === actual ||
    migrationChecksumAlias(name, recorded, actual) !== undefined
  );
}

export function migrationChecksumAlias(
  name: string,
  recorded: string,
  actual: string,
): MigrationAlias | undefined {
  // Rename aliases are deliberately absent: their original sha is accepted only by
  // resolveRenamedLedger, for a row recorded under the original name only.
  return MIGRATION_CHECKSUM_ALIASES.find(
    (a) =>
      a.migration === name &&
      a.ledger_sha === recorded &&
      a.accepted_as_alias_of === actual,
  );
}

/**
 * True when `alias` pins a forward repair that is not in the plan with its exact sha
 * (`fileSha` returns undefined for a step that is not planned).
 */
export function renameAliasRepairMissing(
  alias: (typeof MIGRATION_RENAME_ALIASES)[number],
  fileSha: (name: string) => string | undefined,
): boolean {
  return "repair" in alias && fileSha(alias.repair) !== alias.repair_sha;
}

export type RenameAlias = (typeof MIGRATION_RENAME_ALIASES)[number];

/** Why one MIGRATION_RENAME_ALIASES entry could not be adopted; the migrator throws it. */
export interface RenameRefusal {
  code:
    | "ledger_alias_collision"
    | "ledger_unknown_step"
    | "ledger_alias_repair_missing"
    | "migration_changed";
  alias: RenameAlias;
  message: string;
}

/**
 * The one rename-alias verdict, shared by the migrator (migrationPreflight) and
 * readiness (schemaVerdict), so both reach the same answer from the same physical
 * ledger. Pure: `physical` is never modified and nothing is written.
 *
 * For each MIGRATION_RENAME_ALIASES entry (skipped when the plan itself contains the
 * original name, i.e. an old image's plan):
 *  - only the original name, with exactly `ledger_sha`, the release file planned with
 *    exactly `accepted_as_alias_of` and the pinned repair (if any) planned with exactly
 *    `repair_sha`: adopted. The effective ledger holds the release name with the release
 *    file's sha, so the checksum guard needs no rename lookup afterwards;
 *  - both the original and the release name recorded: ledger_alias_collision, whatever
 *    the shas (never a supported state);
 *  - only the original name with another sha, or a release file that is not planned
 *    with exactly `accepted_as_alias_of`: ledger_unknown_step;
 *  - an exact original row whose pinned repair is missing: ledger_alias_repair_missing;
 *  - only the release name, physically carrying the original `ledger_sha` (hand-edited
 *    history), or any other sha the checksum guard would not accept for the planned
 *    release file: migration_changed.
 * A refused alias's release name is absent from `effective`, so readiness reports it
 * as not applied; the migrator throws the first refusal before any write.
 * `fileSha` returns the planned step's file sha256, or undefined if it is not planned.
 */
export function resolveRenamedLedger(
  physical: ReadonlyMap<string, string>,
  fileSha: (name: string) => string | undefined,
): { effective: Map<string, string>; adopted: RenameAlias[]; refusals: RenameRefusal[] } {
  const effective = new Map(physical);
  const adopted: RenameAlias[] = [];
  const refusals: RenameRefusal[] = [];
  const refuse = (alias: RenameAlias, code: RenameRefusal["code"], message: string) => {
    effective.delete(alias.migration);
    refusals.push({ code, alias, message });
  };
  for (const a of MIGRATION_RENAME_ALIASES) {
    if (fileSha(a.ledger_name) !== undefined) continue;
    const original = physical.get(a.ledger_name);
    const release = physical.get(a.migration);
    if (original !== undefined && release !== undefined)
      refuse(a, "ledger_alias_collision",
        `the ledger records both ${a.ledger_name} and its release name ${a.migration}; nothing is marked, see the runbook decision point`);
    else if (release !== undefined) {
      const planned = fileSha(a.migration);
      if (release === a.ledger_sha)
        refuse(a, "migration_changed",
          `migration ${a.migration} is recorded with the checksum of ${a.ledger_name}; that is hand-edited history, nothing is marked, see the runbook decision point`);
      else if (planned !== undefined && !migrationChecksumMatches(a.migration, release, planned))
        // The migrator's checksum guard refuses this row too; refusing it here keeps
        // readiness (which reads only `effective`) in agreement with the migrator.
        refuse(a, "migration_changed",
          `migration ${a.migration} changed after it was applied; add a new migration instead`);
    } else if (original !== undefined) {
      if (original !== a.ledger_sha || fileSha(a.migration) !== a.accepted_as_alias_of)
        refuse(a, "ledger_unknown_step",
          `the ledger records ${a.ledger_name}, which this image doesn't have or adopt; nothing is marked, see the runbook decision point`);
      else if (renameAliasRepairMissing(a, fileSha))
        refuse(a, "ledger_alias_repair_missing",
          `released migration ${a.ledger_name} requires its exact forward repair`);
      else {
        effective.delete(a.ledger_name);
        effective.set(a.migration, a.accepted_as_alias_of);
        adopted.push(a);
      }
    }
  }
  return { effective, adopted, refusals };
}

// ---------------------------------------------------------------------------
// Runtime role: an exact least-privilege allowlist
// ---------------------------------------------------------------------------

export interface RuntimeRoleConfig {
  mode: "local" | "selfhosted" | "cloudsql" | "supabase" | "rds";
  role: string;
  /** HOOPDB_RUNTIME_ROLE_LOGIN: whether the role logs in itself (true) or is reached through a workload role (false). */
  login?: boolean;
  /** HOOPDB_RUNTIME_WORKLOAD_ROLE: the one role allowed to be a member of the runtime role (no ADMIN OPTION). */
  workload?: string;
  /**
   * HOOPDB_RDS_LAYOUT (rds mode only). "separate-database" (rds-activation/v1) leaves
   * the runtime role with no member at all, so the master-owner creator edge is not
   * accepted there.
   */
  rdsLayout?: "master-owner" | "separate-database";
}

export interface RuntimeTables {
  ledger: string;
  marker: string;
}

/** The exact database surface shared by the 96Bulls service pods. */
export const RUNTIME_APPLICATION_TABLE_PRIVILEGES = {
  "sessions.session_index": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.machines": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.pipeline_events": ["SELECT", "INSERT", "DELETE"],
  "sessions.pipeline_dead_letters": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.pipeline_jobs": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.repos": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.repo_names": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_index_ext": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_summaries": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_verdicts": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_directory": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_directory_users": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_directory_machines": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_directory_rollout": ["SELECT"],
  "sessions.session_directory_resurrection_fences": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_directory_agents": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_directory_relationships": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_directory_event_times": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_directory_event_pending": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.manifest_readiness": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.export_deferred_sessions": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.claimless_uses": ["SELECT", "INSERT", "UPDATE"],
  "sessions.backfill_activation_ready": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.migration_assertion_uses": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.migration_assertion_chunks": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.migration_ingest_audit": ["SELECT", "INSERT"],
  "sessions.migration_base_read_uses": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.claimless_window_activations": ["SELECT", "INSERT"],
  "sessions.session_briefs": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_brief_wakeups": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_brief_attempts": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  // Lane F1 (20261105046000): the session-analysis worker's claim/reserve/complete/fail and sweep.
  "sessions.session_analysis_jobs_v2": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_analysis_requests_v2": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_analysis_result_tickets": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_analysis_ticket_invocations": ["SELECT", "INSERT", "UPDATE", "DELETE"],
  "sessions.session_analysis_ticket_reservations": ["SELECT", "INSERT"],
} as const satisfies Record<string, readonly string[]>;

export const RUNTIME_APPLICATION_SEQUENCES = [
  "sessions.pipeline_jobs_id_seq",
  "sessions.migration_ingest_audit_id_seq",
  "sessions.session_verdicts_id_seq",
  "sessions.session_analysis_ticket_rev_seq",
] as const;

export const RUNTIME_APPLICATION_RLS_TABLES = [
  "sessions.session_index",
  "sessions.machines",
  "sessions.pipeline_events",
  "sessions.pipeline_dead_letters",
  "sessions.pipeline_jobs",
  "sessions.repos",
  "sessions.repo_names",
  "sessions.session_index_ext",
  "sessions.session_summaries",
  "sessions.session_verdicts",
  "sessions.session_directory",
  "sessions.session_directory_users",
  "sessions.session_directory_machines",
  "sessions.session_directory_resurrection_fences",
  "sessions.session_directory_agents",
  "sessions.session_directory_relationships",
  "sessions.session_directory_event_times",
  "sessions.session_directory_event_pending",
  "sessions.manifest_readiness",
  "sessions.export_deferred_sessions",
  "sessions.claimless_uses",
  "sessions.backfill_activation_ready",
  "sessions.migration_assertion_uses",
  "sessions.migration_assertion_chunks",
  "sessions.migration_ingest_audit",
  "sessions.migration_base_read_uses",
  "sessions.claimless_window_activations",
  "sessions.session_briefs",
  "sessions.session_brief_wakeups",
  "sessions.session_brief_attempts",
  "sessions.session_analysis_jobs_v2",
  "sessions.session_analysis_requests_v2",
  "sessions.session_analysis_result_tickets",
  "sessions.session_analysis_ticket_invocations",
  "sessions.session_analysis_ticket_reservations",
] as const;

/**
 * The runtime application relations and functions, read through one function by the ACL
 * install (migrate.ts installRuntimeApplicationAcl), runtimeRoleViolations and the function
 * ACL drift check/preview. Always exactly the three constants above plus
 * RUNTIME_APPLICATION_FUNCTIONS below: every listed relation and function is granted and
 * verified, fail-closed. The indirection exists only so a test can model a previous
 * release's binary (which could not list a relation or function a later migration creates)
 * the way it spies sessionsFunctionAclManifest.
 */
export function runtimeApplicationAclCatalog(): {
  tables: Readonly<Record<string, readonly string[]>>;
  sequences: readonly string[];
  rlsTables: readonly string[];
  functions: readonly string[];
} {
  return {
    tables: RUNTIME_APPLICATION_TABLE_PRIVILEGES,
    sequences: RUNTIME_APPLICATION_SEQUENCES,
    rlsTables: RUNTIME_APPLICATION_RLS_TABLES,
    functions: RUNTIME_APPLICATION_FUNCTIONS,
  };
}

export const RUNTIME_APPLICATION_FUNCTIONS = [
  "sessions.ack_session_brief_documents(uuid,jsonb)",
  "sessions.applied_repo_evidence(jsonb,jsonb)",
  "sessions.backfill_session_brief_documents(integer)",
  "sessions.canonical_remote(text)",
  "sessions.capture_session_replay_pages(text,text,text,text)",
  "sessions.claim_search_feature_copy(text,text,text,uuid)",
  "sessions.claim_search_jobs_v1(integer)",
  "sessions.claim_search_probe_v1()",
  "sessions.claim_session_analysis_cache()",
  "sessions.claim_session_brief_documents(uuid,integer)",
  "sessions.claim_session_large_read(uuid,integer)",
  "sessions.clean_root_commit(text)",
  "sessions.commit_search_feature_copy(text,text,uuid,bigint,text,jsonb,timestamp with time zone)",
  "sessions.coordination_advisor_output_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)",
  "sessions.coordination_advisor_usage_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)",
  "sessions.coordination_advisor_write_facts_v1(text,text,timestamp with time zone,timestamp with time zone,text,integer)",
  "sessions.coordination_advisories_mark_delivered_v1(text,text,text,text,text)",
  "sessions.coordination_advisories_recent_v1(text,text,timestamp with time zone)",
  "sessions.coordination_advisories_sweep_v1()",
  "sessions.coordination_advisories_upsert_v1(text,text,jsonb)",
  "sessions.coordination_advisories_upsert_v2(text,text,jsonb)",
  "sessions.discover_session_large_reads()",
  "sessions.enqueue_session_analysis_cache(text,text,text,text)",
  "sessions.enqueue_session_large_read(text,text,text,text)",
  "sessions.finish_search_feature_copy(text,text,uuid,bigint,text,text)",
  "sessions.finish_session_analysis_cache(text,text,text,text,bigint,text,uuid,text)",
  "sessions.heartbeat_search_feature_copy(text,text,uuid,bigint)",
  "sessions.heartbeat_session_analysis_cache(text,text,text,text,bigint,text,uuid)",
  "sessions.heartbeat_session_large_read(text,text,text,text,uuid)",
  "sessions.ingest_turn_fences_import(jsonb)",
  "sessions.initialize_search_feature_baseline(text,text,uuid,bigint,text,bigint)",
  "sessions.jwt_org_id()",
  "sessions.jwt_workspace_ids()",
  "sessions.legacy_remote(text)",
  "sessions.lock_repo_catalog(text)",
  "sessions.member_of(text,text[])",
  "sessions.publish_session_analysis_cache(text,text,text,text,bigint,text,timestamp with time zone,text,text,text,text,text,text,integer,uuid)",
  "sessions.publish_session_large_read(text,text,text,text,bigint,text,jsonb,text,text,text,text,text,integer,uuid)",
  "sessions.publish_session_replay_pages(text,text,text,text,bigint,text,jsonb,text,text,text,text,text,integer)",
  "sessions.register_search_feature_source(text,text,text,text,text)",
  "sessions.relayfacts_claims_insert_v1(text,text,jsonb)",
  "sessions.relayfacts_claims_supersede_v1(text,text,uuid,uuid)",
  "sessions.relayfacts_claims_v1(text,text,text,text,timestamp with time zone,integer)",
  "sessions.relayfacts_insert_v1(text,text,jsonb)",
  "sessions.relayfacts_supersede_v1(text,text,uuid,uuid)",
  "sessions.repo_backfill_report()",
  "sessions.repo_backfill_step(integer,text)",
  "sessions.repo_group(text,uuid)",
  "sessions.repo_live(text,uuid)",
  "sessions.repo_visibility_ids(text,uuid)",
  "sessions.repos_maintain(integer)",
  "sessions.resolve_repo(text,text,text,timestamp with time zone)",
  "sessions.retry_session_brief_documents(uuid,text)",
  "sessions.retry_session_large_read(text,text,text,text,uuid,text)",
  "sessions.route_session_large_read(text,text,text,text)",
  "sessions.session_analysis_cutover_free(text,text,text,text,timestamp with time zone)",
  "sessions.session_analysis_neon_free(text,text,text)",
  "sessions.session_analysis_schedule_candidates_v1(integer,integer,integer)",
  "sessions.session_analysis_schedule_job_v1(uuid)",
  "sessions.session_analysis_schedule_v1(text,text,text,integer,integer,integer,bigint,bigint)",
  "sessions.session_analysis_source_revision(text,text,text)",
  "sessions.session_directory_project_text(text,text,text)",
  "sessions.session_directory_search_text(text,text,text,text,text,text,text,text)",
  "sessions.session_index_batch(jsonb)",
  "sessions.session_index_scrub_sticky()",
  "sessions.session_intel_controls_v1(text,text)",
  "sessions.session_publication_is_managed(text,text,text,text,text)",
  "sessions.session_publication_lock(jsonb)",
  "sessions.session_publication_probe(jsonb)",
  "sessions.session_publication_register_object(jsonb)",
  "sessions.set_session_state(text,text,text,text,text,text,timestamp with time zone)",
  "sessions.set_session_state_for_publication(text,text,text,text,text,text,bigint,text,timestamp with time zone,text)",
  "sessions.settle_search_job_v1(bigint,uuid,text)",
  "sessions.summary_regeneration_audit_append_v1(jsonb)",
  "sessions.summary_regeneration_audit_purge_v1(integer)",
  "sessions.upsert_machine(text,text,text,text,text,text,timestamp with time zone)",
  "sessions.upsert_session_index(jsonb)",
] as const;

/**
 * Self-host output-facts writers (migration 045040), the staged search reconcile writers
 * (migration 062110) and the staged output facts writers (migration 062140) granted EXECUTE to the consumer login
 * `search_consumer_runtime` only. The live sessions-function gate (db.ts
 * SESSIONS_FUNCTION_GATE_SQL) accepts them when, and only when, current_user is that role.
 * Deliberately NOT part of RUNTIME_APPLICATION_FUNCTIONS: that list feeds
 * installRuntimeApplicationAcl, which would grant them to the general runtime role. Keep in
 * step with the allowlist in supabase/bootstrap/session_consumer_role_verify.sql.
 */
export const CONSUMER_RUNTIME_FUNCTIONS_ROLE = "search_consumer_runtime";
export const CONSUMER_RUNTIME_FUNCTIONS = [
  "sessions.ingest_operator_runtime_upsert(jsonb,text,text)",
  "sessions.output_facts_erase(text,text,text,text[])",
  "sessions.output_facts_reconcile(text,text,text,text[],text,jsonb,jsonb,boolean,bigint)",
  "sessions.output_facts_record_state(text,text,text,text[],text,boolean,timestamp with time zone,timestamp with time zone,bigint,timestamp with time zone)",
  "sessions.output_facts_state(text,text,text,text[],text)",
  // Staged search reconcile writers (migration 062110), same contract.
  "sessions.search_reconcile_abandon_v1(bigint,uuid,text)",
  "sessions.search_reconcile_advance_v1(bigint,uuid,text,text,text[],bigint,bigint,boolean)",
  "sessions.search_reconcile_claim_v1(text,text,text,text,text,bigint,text,integer)",
  "sessions.search_reconcile_diff_page_v1(bigint,uuid,text,text,integer,text)",
  "sessions.search_reconcile_erase_scope_v1(text,text,text,text[])",
  "sessions.search_reconcile_finish_v1(bigint,uuid)",
  "sessions.search_reconcile_stage_batch_v1(bigint,uuid,text,smallint,jsonb,text)",
  // Staged output facts writers (migration 062140), same contract.
  "sessions.staged_facts_read_v1(bigint,uuid,text,text,text[],bigint,integer)",
  "sessions.staged_facts_reconcile_v1(bigint,uuid,text,text,text,text[],text,boolean,bigint)",
  "sessions.staged_facts_seal_v1(bigint,uuid)",
  "sessions.staged_facts_stage_v1(bigint,uuid,jsonb,integer,boolean)",
  "sessions.staged_facts_status_v1(bigint,uuid)",
] as const;

/**
 * The pods use one reviewed, multi-tenant backend identity. This policy is deliberately
 * all-row for that identity: tenant isolation for user-facing requests remains in the
 * authenticated RPCs and application filters, while this role is constrained by exact
 * table/function ACLs, NOBYPASSRLS, no ownership, and no DDL. It must never be granted
 * to a user-facing or otherwise untrusted database role.
 */
export const RUNTIME_APPLICATION_POLICY = "bulls96_trusted_backend";

export interface RoleGrantEdge {
  rolname: string;
  grantor: string;
  grantor_super: boolean;
  admin_option: boolean;
  inherit_option: boolean;
  set_option: boolean;
}

export interface DatabaseTempEvidence {
  effective: boolean;
  direct: boolean;
  public: boolean;
  public_grantable: boolean;
}

/** The one unavoidable PG16+ Supabase creator edge. No names are configurable. */
export function isSupabaseCreatorEdge(
  cfg: Pick<RuntimeRoleConfig, "mode">,
  serverVersion: number,
  edge: RoleGrantEdge,
): boolean {
  return (
    cfg.mode === "supabase" &&
    serverVersion >= 160000 &&
    edge.rolname === "postgres" &&
    edge.grantor === "supabase_admin" &&
    edge.grantor_super &&
    edge.admin_option &&
    !edge.inherit_option &&
    !edge.set_option
  );
}

/**
 * rds mode only, PostgreSQL 16+: the unavoidable automatic creator edge left when the
 * non-superuser RDS master (the migration owner) creates the runtime role. PostgreSQL
 * records it with the bootstrap superuser as grantor (rdsadmin on RDS), ADMIN true and
 * neither INHERIT nor SET, and the creator cannot revoke it. The owner keeps only the
 * ability to manage the role (set or rotate its password, drop it); it gains none of
 * the runtime role's privileges, and the runtime role gains nothing. The member must be
 * the connected migration owner itself, never a configurable name. Master-owner layout
 * only: under HOOPDB_RDS_LAYOUT=separate-database the activation executor is dropped,
 * so the runtime role has no member and any edge is refused.
 */
export function isRdsCreatorEdge(
  cfg: Pick<RuntimeRoleConfig, "mode" | "rdsLayout">,
  serverVersion: number,
  edge: RoleGrantEdge,
  migrationOwner: string,
): boolean {
  return (
    cfg.mode === "rds" &&
    cfg.rdsLayout !== "separate-database" &&
    serverVersion >= 160000 &&
    edge.rolname === migrationOwner &&
    edge.grantor === "rdsadmin" &&
    edge.grantor_super &&
    edge.admin_option &&
    !edge.inherit_option &&
    !edge.set_option
  );
}

/**
 * The one optional workload membership. On PG16+ both per-grant options must keep
 * ordinary privilege inheritance and SET ROLE enabled; on PG15 the query projects
 * the member role's INHERIT attribute and the platform's implicit SET capability.
 * A hosted non-superuser creator is frozen to postgres. Every other grantor must be
 * a catalog-verified superuser.
 */
export function isRuntimeWorkloadEdge(
  cfg: Pick<RuntimeRoleConfig, "mode" | "workload">,
  edge: RoleGrantEdge,
  exactSupabaseCreatorPresent = false,
): boolean {
  return (
    cfg.workload !== undefined &&
    edge.rolname === cfg.workload &&
    !edge.admin_option &&
    edge.inherit_option &&
    edge.set_option &&
    (edge.grantor_super ||
      (cfg.mode === "supabase" &&
        exactSupabaseCreatorPresent &&
        edge.grantor === "postgres"))
  );
}

/** Supabase's frozen database baseline leaves TEMPORARY granted to PUBLIC. */
export function isSupabasePublicTemp(
  cfg: Pick<RuntimeRoleConfig, "mode">,
  evidence: DatabaseTempEvidence,
): boolean {
  return (
    cfg.mode === "supabase" &&
    evidence.effective &&
    !evidence.direct &&
    evidence.public &&
    !evidence.public_grantable
  );
}

/**
 * Approved for the runtime role, and nothing else:
 *   USAGE on schema sessions; SELECT on the ledger and the readiness marker; the exact
 *   application table/function/sequence ACL and RLS policies declared above;
 *   CONNECT on the current database, which is REQUIRED (effective), as it is for the
 *   workload role when one is configured.
 * Refused, among everything else: effective TEMPORARY on the database, except the exact
 * PUBLIC-derived Supabase baseline (see the runbook), and EXECUTE on any unlisted
 * sessions function. Trigger functions remain excluded because triggers fire without
 * their caller holding EXECUTE.
 *
 * Coverage, stated exactly:
 *   current database  effective privileges in every non-system schema: tables, views,
 *                     sequences (any privilege), SECURITY DEFINER functions (EXECUTE),
 *                     every sessions function (EXECUTE), CREATE on any schema, CREATE
 *                     and TEMPORARY on the database; default privileges in sessions.
 *   every database    direct references naming the role (pg_shdepend): ownership,
 *                     ACL entries, default ACLs, policies.
 *   not covered       PUBLIC-derived privileges in other databases (for example
 *                     CONNECT to another database through PUBLIC: keep one database
 *                     per cluster, or revoke PUBLIC CONNECT there), and SECURITY INVOKER
 *                     functions outside sessions, which run with the caller's own
 *                     privileges (extension functions are reviewed with the extension).
 * phase "pre" (before any write) ignores PUBLIC-derived EXECUTE on sessions functions:
 * the migrator revokes that in the same transaction as validation. phase "post" counts
 * every EXECUTE.
 */
export async function runtimeRoleViolations(
  client: GuardClient,
  cfg: RuntimeRoleConfig,
  tables: RuntimeTables,
  phase: "pre" | "post" = "post",
  heldSql: readonly string[] = [],
): Promise<string[]> {
  const out: string[] = [];
  const migrationOwner = cfg.mode === "rds"
    ? (await client.query<{ me: string }>("SELECT current_user AS me")).rows[0]!.me
    : "";
  const serverVersion = Number(
    (
      await client.query<{ server_version_num: string }>(
        "SELECT current_setting('server_version_num') AS server_version_num",
      )
    ).rows[0]?.server_version_num ?? "0",
  );
  const role = (
    await client.query<{
      oid: number;
      rolsuper: boolean;
      rolcreatedb: boolean;
      rolcreaterole: boolean;
      rolreplication: boolean;
      rolbypassrls: boolean;
      rolcanlogin: boolean;
    }>(
      "SELECT oid::int AS oid, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolcanlogin FROM pg_roles WHERE rolname = $1",
      [cfg.role],
    )
  ).rows[0];
  if (!role) return [`role ${cfg.role} does not exist`];
  for (const [flag, label] of [
    ["rolsuper", "SUPERUSER"],
    ["rolcreatedb", "CREATEDB"],
    ["rolcreaterole", "CREATEROLE"],
    ["rolreplication", "REPLICATION"],
    ["rolbypassrls", "BYPASSRLS"],
  ] as const)
    if (role[flag]) out.push(label);
  if (cfg.login === undefined)
    out.push(
      "HOOPDB_RUNTIME_ROLE_LOGIN must be set for a dedicated runtime role",
    );
  else if (role.rolcanlogin !== cfg.login)
    out.push(
      role.rolcanlogin
        ? "LOGIN (configured NOLOGIN)"
        : "NOLOGIN (configured LOGIN)",
    );

  for (const m of (
    await client.query<{ rolname: string }>(
      "SELECT r.rolname FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid WHERE m.member = $1::oid ORDER BY 1",
      [role.oid],
    )
  ).rows)
    out.push(`member of ${m.rolname}`);
  const members =
    serverVersion >= 160000
      ? (
          await client.query<{
            rolname: string;
            grantor: string;
            grantor_super: boolean;
            admin_option: boolean;
            inherit_option: boolean;
            set_option: boolean;
          }>(
            `SELECT r.rolname, g.rolname AS grantor, g.rolsuper AS grantor_super,
                  m.admin_option, m.inherit_option, m.set_option
             FROM pg_auth_members m
             JOIN pg_roles r ON r.oid = m.member
             JOIN pg_roles g ON g.oid = m.grantor
            WHERE m.roleid = $1::oid ORDER BY 1, 2`,
            [role.oid],
          )
        ).rows
      : (
          await client.query<{
            rolname: string;
            grantor: string;
            grantor_super: boolean;
            admin_option: boolean;
            inherit_option: boolean;
            set_option: boolean;
          }>(
            `SELECT r.rolname, g.rolname AS grantor, g.rolsuper AS grantor_super,
                  m.admin_option, r.rolinherit AS inherit_option, true AS set_option
             FROM pg_auth_members m
             JOIN pg_roles r ON r.oid = m.member
             JOIN pg_roles g ON g.oid = m.grantor
            WHERE m.roleid = $1::oid ORDER BY 1, 2`,
            [role.oid],
          )
        ).rows;
  const supabaseCreatorPresent = members.some((m) =>
    isSupabaseCreatorEdge(cfg, serverVersion, m),
  );
  for (const m of members) {
    // PostgreSQL 16+ necessarily gives a non-superuser CREATEROLE creator an ADMIN
    // membership in every custom role it creates. Supabase's bootstrap superuser is
    // the recorded grantor, while postgres receives neither INHERIT nor SET. This one
    // catalog-exact edge is compatible only with Supabase and may coexist only with
    // the separately validated workload edge. No name is environment-configurable.
    const supabaseCreatorEdge = isSupabaseCreatorEdge(cfg, serverVersion, m);
    if (
      supabaseCreatorEdge ||
      isRdsCreatorEdge(cfg, serverVersion, m, migrationOwner) ||
      isRuntimeWorkloadEdge(cfg, m, supabaseCreatorPresent)
    )
      continue;
    out.push(
      `granted to ${m.rolname} by ${m.grantor} with ADMIN=${m.admin_option} INHERIT=${m.inherit_option} SET=${m.set_option}`,
    );
  }

  const catalog = runtimeApplicationAclCatalog();
  const applicationTables = Object.keys(catalog.tables);
  const ids = (
    await client.query<{
      db: number;
      sessions: number | null;
      ledger: number | null;
      marker: number | null;
      relations: number[];
      functions: number[];
      policies: number[];
    }>(
      `SELECT (SELECT oid::int FROM pg_database WHERE datname = current_database()) AS db,
              to_regnamespace('sessions')::oid::int AS sessions,
              to_regclass($1)::oid::int AS ledger, to_regclass($2)::oid::int AS marker,
              ARRAY(SELECT to_regclass(x)::oid::int FROM unnest($3::text[]) x WHERE to_regclass(x) IS NOT NULL) AS relations,
              ARRAY(SELECT to_regprocedure(x)::oid::int FROM unnest($4::text[]) x WHERE to_regprocedure(x) IS NOT NULL) AS functions,
              ARRAY(SELECT p.oid::int FROM pg_policy p WHERE p.polname = $5 AND p.polrelid = ANY(
                ARRAY(SELECT to_regclass(x)::oid FROM unnest($6::text[]) x WHERE to_regclass(x) IS NOT NULL))) AS policies`,
      [
        tables.ledger,
        tables.marker,
        [...applicationTables, ...catalog.sequences],
        [...catalog.functions],
        RUNTIME_APPLICATION_POLICY,
        [...catalog.rlsTables],
      ],
    )
  ).rows[0]!;
  // Every owner, ACL, policy and initial-privilege reference naming the role, in every
  // database of the cluster (pg_shdepend). Only the approved ACL entries may remain.
  for (const d of (
    await client.query<{
      dbid: number;
      cls: string;
      objid: number;
      objsubid: number;
      deptype: string;
      descr: string;
    }>(
      `SELECT d.dbid::int AS dbid, d.classid::regclass::text AS cls, d.objid::int AS objid, d.objsubid, d.deptype::text AS deptype,
              CASE WHEN d.dbid IN (0, (SELECT oid FROM pg_database WHERE datname = current_database()))
                   THEN pg_describe_object(d.classid, d.objid, d.objsubid)
                   ELSE format('an object in database %I', db.datname) END AS descr
         FROM pg_shdepend d LEFT JOIN pg_database db ON db.oid = d.dbid
        WHERE d.refclassid = 'pg_authid'::regclass AND d.refobjid = $1::oid
        ORDER BY 6`,
      [role.oid],
    )
  ).rows) {
    const approved =
      d.deptype === "a" &&
      d.objsubid === 0 &&
      ((d.dbid === ids.db &&
        d.cls === "pg_namespace" &&
        d.objid === ids.sessions) ||
        (d.dbid === ids.db &&
          d.cls === "pg_class" &&
          (d.objid === ids.ledger ||
            d.objid === ids.marker ||
            ids.relations.includes(d.objid))) ||
        (d.dbid === ids.db &&
          d.cls === "pg_proc" &&
          ids.functions.includes(d.objid)) ||
        (d.dbid === 0 && d.cls === "pg_database" && d.objid === ids.db));
    const approvedPolicy =
      d.deptype === "r" &&
      d.dbid === ids.db &&
      d.cls === "pg_policy" &&
      ids.policies.includes(d.objid);
    if (approved || approvedPolicy) continue;
    const verb =
      d.deptype === "o"
        ? "owns"
        : d.deptype === "a"
          ? "has privileges on"
          : d.deptype === "r"
            ? "is named in policy"
            : "is referenced by";
    out.push(`${verb} ${d.descr}`);
  }
  // Exact privileges on the approved objects (direct aclitems).
  const direct = await client.query<{
    what: string;
    privilege_type: string;
    is_grantable: boolean;
  }>(
    `SELECT 'schema sessions' AS what, a.privilege_type, a.is_grantable FROM pg_namespace n, aclexplode(n.nspacl) a
      WHERE n.nspname = 'sessions' AND a.grantee = $1::oid
     UNION ALL
     SELECT c.oid::regclass::text, a.privilege_type, a.is_grantable FROM pg_class c, aclexplode(c.relacl) a
      WHERE c.oid IN (coalesce(to_regclass($2), 0), coalesce(to_regclass($3), 0)) AND a.grantee = $1::oid
     UNION ALL
     SELECT 'database ' || d.datname, a.privilege_type, a.is_grantable FROM pg_database d, aclexplode(d.datacl) a
      WHERE d.datname = current_database() AND a.grantee = $1::oid`,
    [role.oid, tables.ledger, tables.marker],
  );
  for (const p of direct.rows) {
    const ok =
      p.what === "schema sessions"
        ? p.privilege_type === "USAGE"
        : p.what.startsWith("database ")
          ? p.privilege_type === "CONNECT"
          : p.privilege_type === "SELECT";
    if (!ok || p.is_grantable)
      out.push(
        `${p.what}: ${p.privilege_type}${p.is_grantable ? " WITH GRANT OPTION" : ""} is not approved`,
      );
  }
  // Effective privileges, however obtained (PUBLIC, memberships, defaults), in every
  // non-system schema of the current database.
  const NONSYSTEM = `n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\\_toast%' AND n.nspname NOT LIKE 'pg\\_temp%'`;
  const db = (
    await client.query<{
      create: boolean;
      temp: boolean;
      direct_temp: boolean;
      public_temp: boolean;
      public_temp_grantable: boolean;
      connect: boolean;
      wl_connect: boolean | null;
    }>(
      `SELECT has_database_privilege($1::oid, current_database(), 'CREATE') AS create,
              has_database_privilege($1::oid, current_database(), 'TEMPORARY') AS temp,
              EXISTS (SELECT 1 FROM pg_database x, aclexplode(coalesce(x.datacl, acldefault('d', x.datdba))) a
                       WHERE x.datname = current_database() AND a.grantee = $1::oid
                         AND a.privilege_type = 'TEMPORARY') AS direct_temp,
              EXISTS (SELECT 1 FROM pg_database x, aclexplode(coalesce(x.datacl, acldefault('d', x.datdba))) a
                       WHERE x.datname = current_database() AND a.grantee = 0
                         AND a.privilege_type = 'TEMPORARY') AS public_temp,
              EXISTS (SELECT 1 FROM pg_database x, aclexplode(coalesce(x.datacl, acldefault('d', x.datdba))) a
                       WHERE x.datname = current_database() AND a.grantee = 0
                         AND a.privilege_type = 'TEMPORARY' AND a.is_grantable) AS public_temp_grantable,
              has_database_privilege($1::oid, current_database(), 'CONNECT') AS connect,
              (SELECT has_database_privilege(r.oid, current_database(), 'CONNECT') FROM pg_roles r WHERE r.rolname = $2) AS wl_connect`,
      [role.oid, cfg.workload ?? null],
    )
  ).rows[0]!;
  if (db.create) out.push("CREATE on the database");
  if (
    db.temp &&
    !isSupabasePublicTemp(cfg, {
      effective: db.temp,
      direct: db.direct_temp,
      public: db.public_temp,
      public_grantable: db.public_temp_grantable,
    })
  )
    out.push(
      "TEMPORARY on the database is not the exact PUBLIC-derived Supabase baseline (revoke it from PUBLIC outside Supabase, see the runbook)",
    );
  if (!db.connect) out.push("no CONNECT on the database (required)");
  if (cfg.workload && db.wl_connect !== true)
    out.push(
      `workload role ${cfg.workload} has no CONNECT on the database (required)`,
    );
  for (const sc of (
    await client.query<{ nspname: string }>(
      `SELECT n.nspname FROM pg_namespace n WHERE ${NONSYSTEM} AND has_schema_privilege($1::oid, n.oid, 'CREATE') ORDER BY 1`,
      [role.oid],
    )
  ).rows)
    out.push(`CREATE on schema ${sc.nspname}`);
  // Schema USAGE: an exact allowlist. sessions is approved; public is PostgreSQL's own
  // PUBLIC default (non-mutating: it only lets the role resolve names there, and every
  // object in public is checked above and below). Any other non-system schema is refused.
  // Type USAGE through PUBLIC (PostgreSQL's default for every type) is accepted as
  // non-mutating; a type grant naming the role is a pg_shdepend reference, refused above.
  for (const sc of (
    await client.query<{ nspname: string }>(
      `SELECT n.nspname FROM pg_namespace n WHERE ${NONSYSTEM} AND n.nspname NOT IN ('sessions', 'public')
          AND has_schema_privilege($1::oid, n.oid, 'USAGE') ORDER BY 1`,
      [role.oid],
    )
  ).rows)
    out.push(
      `USAGE on schema ${sc.nspname} (only sessions and public are accepted)`,
    );
  // PostgreSQL 17+ MAINTAIN (VACUUM, ANALYZE, REINDEX, REFRESH, CLUSTER, LOCK): refused on
  // any relation. The privilege does not exist before 17, so the check is version-guarded.
  if (
    Number(
      (
        await client.query<{ v: string }>(
          "SELECT current_setting('server_version_num') AS v",
        )
      ).rows[0]?.v,
    ) >= 170000
  )
    for (const m of (
      await client.query<{ rel: string }>(
        `SELECT c.oid::regclass::text AS rel FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE ${NONSYSTEM} AND c.relkind IN ('r', 'p', 'm')
            -- sessions becomes reachable when this same migrator grants the approved
            -- USAGE, so preflight must treat it as reachable already.
            AND (n.nspname = 'sessions' OR has_schema_privilege($1::oid, n.oid, 'USAGE'))
            AND CASE WHEN c.relkind IN ('r', 'p', 'm') THEN has_table_privilege($1::oid, c.oid, 'MAINTAIN') ELSE false END ORDER BY 1`,
        [role.oid],
      )
    ).rows)
      out.push(`MAINTAIN on ${m.rel}`);
  const effectiveTables = (
    await client.query<{ rel: string; privs: string }>(
      `SELECT c.oid::regclass::text AS rel,
              concat_ws(',', CASE WHEN has_table_privilege($1::oid, c.oid, 'SELECT') THEN 'SELECT' END,
                CASE WHEN has_table_privilege($1::oid, c.oid, 'INSERT') THEN 'INSERT' END,
                CASE WHEN has_table_privilege($1::oid, c.oid, 'UPDATE') THEN 'UPDATE' END,
                CASE WHEN has_table_privilege($1::oid, c.oid, 'DELETE') THEN 'DELETE' END,
                CASE WHEN has_table_privilege($1::oid, c.oid, 'TRUNCATE') THEN 'TRUNCATE' END,
                CASE WHEN has_table_privilege($1::oid, c.oid, 'REFERENCES') THEN 'REFERENCES' END,
                CASE WHEN has_table_privilege($1::oid, c.oid, 'TRIGGER') THEN 'TRIGGER' END,
                CASE WHEN NOT has_table_privilege($1::oid, c.oid, 'SELECT, INSERT, UPDATE, REFERENCES') AND has_any_column_privilege($1::oid, c.oid, 'SELECT, INSERT, UPDATE, REFERENCES') THEN 'column' END) AS privs
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE ${NONSYSTEM} AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
          AND (n.nspname = 'sessions' OR has_schema_privilege($1::oid, n.oid, 'USAGE')) ORDER BY 1`,
      [role.oid],
    )
  ).rows;
  const expectedTablePrivileges = new Map<string, readonly string[]>([
    [tables.ledger, ["SELECT"]],
    [tables.marker, ["SELECT"]],
    ...Object.entries(catalog.tables),
  ]);
  for (const t of effectiveTables) {
    const actual = t.privs ? t.privs.split(",") : [];
    const expected = expectedTablePrivileges.get(t.rel) ?? [];
    const unexpected = actual.filter((p) => !expected.includes(p));
    const missing = phase === "post" ? expected.filter((p) => !actual.includes(p)) : [];
    if (unexpected.length) out.push(`${unexpected.join(",")} on ${t.rel}`);
    if (missing.length) out.push(`missing ${missing.join(",")} on ${t.rel}`);
  }
  const effectiveSequences = (
    await client.query<{ rel: string; privs: string }>(
      `SELECT c.oid::regclass::text AS rel,
              concat_ws(',', CASE WHEN has_sequence_privilege($1::oid, c.oid, 'USAGE') THEN 'USAGE' END,
                CASE WHEN has_sequence_privilege($1::oid, c.oid, 'SELECT') THEN 'SELECT' END,
                CASE WHEN has_sequence_privilege($1::oid, c.oid, 'UPDATE') THEN 'UPDATE' END) AS privs
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE ${NONSYSTEM} AND c.relkind = 'S'
          AND (n.nspname = 'sessions' OR has_schema_privilege($1::oid, n.oid, 'USAGE'))
          -- CASE: AND order is not guaranteed, and the function errors on a non-sequence.
          AND CASE WHEN c.relkind = 'S' THEN has_sequence_privilege($1::oid, c.oid, 'USAGE, SELECT, UPDATE') ELSE false END ORDER BY 1`,
      [role.oid],
    )
  ).rows;
  for (const q of effectiveSequences) {
    const approved = catalog.sequences.includes(q.rel);
    if (!approved && q.privs) out.push(`privileges on sequence ${q.rel}`);
    if (approved && q.privs !== "USAGE")
      out.push(`${q.privs} on sequence ${q.rel} (only USAGE is approved)`);
  }
  if (phase === "post")
    for (const sequence of catalog.sequences)
      if (!effectiveSequences.some((q) => q.rel === sequence && q.privs === "USAGE"))
        out.push(`missing USAGE on sequence ${sequence}`);
  const effectiveFunctions = (
    await client.query<{ fn: string }>(
      `SELECT p.oid::regprocedure::text AS fn FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE ${NONSYSTEM} AND (n.nspname = 'sessions' OR p.prosecdef)
          AND has_function_privilege($1::oid, p.oid, 'EXECUTE')
          -- Before any write, PUBLIC-derived EXECUTE on sessions functions is left to the
          -- revoke that runs in the validation transaction.
          AND NOT ($2 = 'pre' AND n.nspname = 'sessions'
                   AND (p.proacl IS NULL OR EXISTS (SELECT 1 FROM aclexplode(p.proacl) a WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE')))
        ORDER BY 1`,
      [role.oid, phase],
    )
  ).rows;
  for (const fnr of effectiveFunctions)
    if (!catalog.functions.includes(fnr.fn))
      out.push(`EXECUTE on ${fnr.fn}`);
  if (phase === "post") {
    // Release-target prefix scope (as in sessionsFunctionAclDrift): a listed function may
    // lack EXECUTE only when it is ABSENT from the catalog and a held step creates it.
    const heldCreates = createdSessionsFunctions(heldSql);
    const heldAbsent = new Set(
      heldCreates.size
        ? (
            await client.query<{ fn: string }>(
              "SELECT x AS fn FROM unnest($1::text[]) x WHERE to_regprocedure(x) IS NULL",
              [catalog.functions.filter((fn) => heldCreates.has(fn))],
            )
          ).rows.map((r) => r.fn)
        : [],
    );
    for (const fn of catalog.functions)
      if (!heldAbsent.has(fn) && !effectiveFunctions.some((row) => row.fn === fn))
        out.push(`missing EXECUTE on ${fn}`);
  }

  const grantable = (
    await client.query<{ what: string }>(
      `SELECT c.oid::regclass::text || ':' || a.privilege_type AS what
         FROM pg_class c, aclexplode(c.relacl) a WHERE a.grantee = $1::oid AND a.is_grantable
       UNION ALL
       SELECT p.oid::regprocedure::text || ':EXECUTE' FROM pg_proc p, aclexplode(p.proacl) a
        WHERE a.grantee = $1::oid AND a.is_grantable
       ORDER BY 1`,
      [role.oid],
    )
  ).rows;
  for (const row of grantable) out.push(`${row.what} WITH GRANT OPTION is not approved`);

  const policies = (
    await client.query<{
      rel: string;
      name: string;
      permissive: boolean;
      command: string;
      roles: number[];
      using_expr: string | null;
      check_expr: string | null;
    }>(
      `SELECT p.polrelid::regclass::text AS rel, p.polname AS name, p.polpermissive AS permissive,
              p.polcmd::text AS command, p.polroles::oid[]::int[] AS roles,
              pg_get_expr(p.polqual, p.polrelid) AS using_expr,
              pg_get_expr(p.polwithcheck, p.polrelid) AS check_expr
         FROM pg_policy p WHERE $1::oid = ANY(p.polroles) ORDER BY 1, 2`,
      [role.oid],
    )
  ).rows;
  for (const policy of policies) {
    const exact =
      catalog.rlsTables.includes(policy.rel) &&
      policy.name === RUNTIME_APPLICATION_POLICY &&
      policy.permissive && policy.command === "*" &&
      policy.roles.length === 1 && policy.roles[0] === role.oid &&
      policy.using_expr === "true" && policy.check_expr === "true";
    if (!exact) out.push(`unapproved policy ${policy.name} on ${policy.rel}`);
  }
  if (phase === "post")
    for (const rel of catalog.rlsTables)
      if (!policies.some((p) => p.rel === rel && p.name === RUNTIME_APPLICATION_POLICY))
        out.push(`missing policy ${RUNTIME_APPLICATION_POLICY} on ${rel}`);
  // Detection only: a per-schema default-privileges GRANT in sessions naming PUBLIC or the
  // role is refused. This is NOT a schema-scoped fix for PostgreSQL's built-in PUBLIC
  // EXECUTE on new functions: per-schema ALTER DEFAULT PRIVILEGES cannot revoke a global
  // or built-in default. That residual is handled by the per-run revoke, the live gate
  // and the activation gate (runbook "Function boundary").
  for (const d of (
    await client.query<{ objtype: string }>(
      `SELECT d.defaclobjtype::text AS objtype FROM pg_default_acl d, aclexplode(d.defaclacl) a
        WHERE d.defaclnamespace = coalesce(to_regnamespace('sessions')::oid, 0) AND a.grantee IN (0, $1::oid) ORDER BY 1`,
      [role.oid],
    )
  ).rows)
    out.push(
      `default privileges in schema sessions grant PUBLIC or the runtime role (${d.objtype})`,
    );
  return out;
}

// ---------------------------------------------------------------------------
// One migration authority: a contiguous ledger prefix and no unledgered footprint
// ---------------------------------------------------------------------------

export interface InventoryObject {
  kind:
    "relation" | "index" | "function" | "type" | "trigger" | "policy" | "role";
  name: string;
  /** The table, for triggers and policies. */
  on?: string;
}

const IDENT = `"?[A-Za-z_][\\w$]*"?(?:\\."?[A-Za-z_][\\w$]*"?)?`;
const norm = (n: string) =>
  n
    .split(".")
    .map((p) => (p.startsWith('"') ? p.slice(1, -1) : p.toLowerCase()))
    .join(".");

/**
 * Removes SQL comments, but never inside a single-quoted string ('' escapes) or a
 * dollar-quoted body ($tag$...$tag$): a literal such as '\.git/*$' must not start a
 * comment. Block comments nest, as in PostgreSQL.
 */
export function stripComments(sql: string): string {
  let out = "";
  let i = 0;
  while (i < sql.length) {
    const c = sql[i]!;
    const next = sql[i + 1];
    if (c === "-" && next === "-") {
      const end = sql.indexOf("\n", i);
      i = end < 0 ? sql.length : end;
      out += " ";
    } else if (c === "/" && next === "*") {
      let depth = 1;
      i += 2;
      while (i < sql.length && depth > 0) {
        if (sql[i] === "/" && sql[i + 1] === "*") (depth++, (i += 2));
        else if (sql[i] === "*" && sql[i + 1] === "/") (depth--, (i += 2));
        else i++;
      }
      out += " ";
    } else if (c === "'") {
      let j = i + 1;
      while (j < sql.length) {
        if (sql[j] === "'" && sql[j + 1] === "'") j += 2;
        else if (sql[j] === "'") break;
        else j++;
      }
      out += sql.slice(i, j + 1);
      i = j + 1;
    } else if (c === "$") {
      const tag = /^\$[A-Za-z_]*\$/.exec(sql.slice(i))?.[0];
      if (tag) {
        const end = sql.indexOf(tag, i + tag.length);
        const stop = end < 0 ? sql.length : end + tag.length;
        out += sql.slice(i, stop);
        i = stop;
      } else ((out += c), i++);
    } else ((out += c), i++);
  }
  return out;
}

/**
 * Every object a migration file creates, read from its CREATE statements (comments
 * stripped; temporary objects, schemas and extensions excluded). A test checks that
 * the union covers every object a full migration leaves in the sessions schema.
 */
export function inventoryOf(sql: string): InventoryObject[] {
  const text = stripComments(sql);
  const out: InventoryObject[] = [];
  const add = (o: InventoryObject) => {
    if (!o.name.includes("%")) out.push(o);
  };
  const main = new RegExp(
    `\\bCREATE\\s+(?:OR\\s+REPLACE\\s+)?(?:UNIQUE\\s+)?(TEMP\\s+|TEMPORARY\\s+|UNLOGGED\\s+)?(MATERIALIZED\\s+VIEW|TABLE|VIEW|SEQUENCE|INDEX|FUNCTION|PROCEDURE|TYPE|ROLE)\\s+(?:CONCURRENTLY\\s+)?(?:IF\\s+NOT\\s+EXISTS\\s+)?(${IDENT})`,
    "gi",
  );
  for (const m of text.matchAll(main)) {
    const temp = (m[1] ?? "").trim().toUpperCase();
    if (temp === "TEMP" || temp === "TEMPORARY") continue;
    const kind = m[2]!.toUpperCase().replace(/\s+/g, " ");
    const name = m[3]!;
    if (kind === "INDEX" && name.toUpperCase() === "ON") continue; // unnamed index
    add({
      kind:
        kind === "INDEX"
          ? "index"
          : kind === "FUNCTION" || kind === "PROCEDURE"
            ? "function"
            : kind === "TYPE"
              ? "type"
              : kind === "ROLE"
                ? "role"
                : "relation",
      name: norm(name),
    });
  }
  for (const m of text.matchAll(
    new RegExp(
      `\\bCREATE\\s+(?:OR\\s+REPLACE\\s+)?(?:CONSTRAINT\\s+)?TRIGGER\\s+(${IDENT})[\\s\\S]*?\\bON\\s+(${IDENT})`,
      "gi",
    ),
  ))
    add({ kind: "trigger", name: norm(m[1]!), on: norm(m[2]!) });
  for (const m of text.matchAll(
    new RegExp(`\\bCREATE\\s+POLICY\\s+(${IDENT})\\s+ON\\s+(${IDENT})`, "gi"),
  ))
    add({ kind: "policy", name: norm(m[1]!), on: norm(m[2]!) });
  return out;
}

const key = (o: InventoryObject) =>
  `${o.kind}:${o.name}${o.on ? `@${o.on}` : ""}`;

async function exists(
  client: GuardClient,
  o: InventoryObject,
): Promise<boolean> {
  const [schema, name] = o.name.includes(".")
    ? o.name.split(".")
    : ["public", o.name];
  const one = async (sql: string, params: unknown[]) =>
    Boolean((await client.query<{ e: boolean }>(sql, params)).rows[0]?.e);
  try {
    switch (o.kind) {
      case "relation":
        return one("SELECT to_regclass($1) IS NOT NULL AS e", [o.name]);
      case "index":
        return o.name.includes(".")
          ? one("SELECT to_regclass($1) IS NOT NULL AS e", [o.name])
          : one(
              "SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1 AND relkind IN ('i', 'I')) AS e",
              [o.name],
            );
      case "function":
        return one(
          "SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1 AND p.proname = $2) AS e",
          [schema, name],
        );
      case "type":
        return one(
          "SELECT EXISTS (SELECT 1 FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = $1 AND t.typname = $2) AS e",
          [schema, name],
        );
      case "trigger":
        return one(
          "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = $1 AND tgrelid = to_regclass($2)) AS e",
          [o.name, o.on],
        );
      case "policy":
        return one(
          "SELECT EXISTS (SELECT 1 FROM pg_policy WHERE polname = $1 AND polrelid = to_regclass($2)) AS e",
          [o.name, o.on],
        );
      case "role":
        return one(
          "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1) AS e",
          [o.name],
        );
    }
  } catch {
    return true; // can't look: fail closed, as if the object were there
  }
}

type AdoptableIndexState = "absent" | "adoptable" | "not_ready" | "mismatch";

/** The declared index's catalog state (ADOPTABLE_INDEX_STATE_SQL). Throws if it can't look. */
async function adoptableIndexState(
  client: GuardClient,
  x: AdoptableIndex,
): Promise<{ state: AdoptableIndexState; tableExists: boolean }> {
  const row = (
    await client.query<{ state: AdoptableIndexState; table_exists: boolean }>(
      ADOPTABLE_INDEX_STATE_SQL,
      [x.name, x.table, x.def],
    )
  ).rows[0];
  if (!row) throw new Error("no catalog row");
  return { state: row.state, tableExists: Boolean(row.table_exists) };
}

/**
 * The reviewed adoptable-index allowance (ADOPTABLE_INDEXES): true only when `step`
 * declares index `name` adoptable, the step's whole inventory is its declared indexes
 * plus the functions it declares it only replaces (ADOPTABLE_INDEX_STEPS[step].replaces),
 * and the live index is the exact declared one (state `adoptable`, see
 * ADOPTABLE_INDEX_STATE_SQL). Fails closed.
 */
async function adoptableIndex(
  client: GuardClient,
  step: string,
  inventory: InventoryObject[],
  name: string,
): Promise<boolean> {
  const declared = ADOPTABLE_INDEXES[step];
  const x = declared?.find((d) => d.name === name);
  if (!declared || !x) return false;
  const replaces = ADOPTABLE_INDEX_STEPS[step]?.replaces ?? [];
  const creates = ADOPTABLE_INDEX_STEPS[step]?.creates ?? [];
  if (
    !inventory.every((o) =>
      o.kind === "index"
        ? declared.some((d) => d.name === o.name)
        : o.kind === "function" && (replaces.includes(o.name) || creates.includes(o.name)),
    )
  )
    return false;
  try {
    return (await adoptableIndexState(client, x)).state === "adoptable";
  } catch {
    return false; // can't look: fail closed, not adoptable
  }
}

/** Why a declared index of `step` is not adoptable, for the refusal text (empty if unknown). */
async function adoptableIndexReason(
  client: GuardClient,
  step: string,
  name: string,
): Promise<string> {
  const x = ADOPTABLE_INDEXES[step]?.find((d) => d.name === name);
  if (!x) return "";
  try {
    const { state } = await adoptableIndexState(client, x);
    if (state === "not_ready")
      return ": INVALID or still building (a CREATE INDEX CONCURRENTLY may still be running: check pg_stat_progress_create_index before any DROP INDEX CONCURRENTLY)";
    if (state === "mismatch")
      return `: not the declared definition (${x.def}), or backs a constraint, or a second index of that name exists`;
  } catch {
    // can't look: the generic refusal stands
  }
  return "";
}

/**
 * The adoptable-index steps' blocking-build decision, read-only, before any write (the
 * migrator writes its 'pending' readiness marker only after this passes, and the release
 * plan runs the same check). For every UNLEDGERED step in ADOPTABLE_INDEXES that the run will
 * apply and each of its declared indexes, the same table the step itself applies (20261105044020).
 * `opts.held` names the steps a release target holds (pending steps after the target; see
 * migrationTargetSplit): they are never applied or ledgered by this run, so they are skipped here
 * too and are preflighted by the later release whose window includes them. Without a release
 * target nothing is held and every unledgered adoptable step is checked:
 *   adoptable (exact, valid, ready, no constraint)             accepted, the step adopts it;
 *   absent, table not created yet                              accepted (an earlier step creates it empty);
 *   absent, table empty                                        accepted, the step creates it;
 *   absent, table populated, no opt-in                         REFUSED: prebuild it CONCURRENTLY;
 *   absent, table populated, allowBlockingIndexBuild           accepted (blocking build; never production);
 *   absent, emptiness not provable (probe error, RLS, ...)     REFUSED (the step would raise too);
 *   not_ready (INVALID / still building), mismatch             REFUSED.
 * Emptiness is `SELECT EXISTS(SELECT 1 FROM <table> LIMIT 1)` with row_security off, so RLS
 * can never make a populated table look empty (a role RLS applies to gets an error, which
 * refuses). It takes ACCESS SHARE only; row_security is restored afterwards.
 *   index_prebuild_required   any refusal above, naming each index and table.
 */
export async function adoptableIndexBuildPreflight(
  client: GuardClient,
  schemaSteps: GuardStep[],
  ledger: Map<string, string>,
  opts: { allowBlockingIndexBuild?: boolean; held?: ReadonlySet<string> } = {},
): Promise<void> {
  const allow = opts.allowBlockingIndexBuild === true;
  const refused: string[] = [];
  const packets = new Set<string>();
  for (const step of schemaSteps) {
    const declared = ADOPTABLE_INDEXES[step.name];
    if (!declared?.length || ledger.has(step.name) || opts.held?.has(step.name)) continue;
    const before = refused.length;
    for (const x of declared) {
      const where = `index sessions.${x.name} on ${x.table} (${step.name})`;
      let state: AdoptableIndexState;
      let tableExists: boolean;
      try {
        ({ state, tableExists } = await adoptableIndexState(client, x));
      } catch {
        refused.push(`${where}: its catalog state could not be read`);
        continue;
      }
      if (state === "adoptable") continue;
      if (state === "not_ready") {
        refused.push(
          `${where} is INVALID or still building: if a CREATE INDEX CONCURRENTLY is still running (pg_stat_progress_create_index) let it finish and rerun; only a failed build is dropped, with DROP INDEX CONCURRENTLY`,
        );
        continue;
      }
      if (state === "mismatch") {
        refused.push(
          `${where} exists but is not the declared index (expected exactly: ${x.def}; not backing a constraint, the only index of that name); reconcile it by hand`,
        );
        continue;
      }
      if (!tableExists) continue;
      let populated: boolean;
      try {
        populated = await tablePopulated(client, x.table);
      } catch {
        refused.push(
          `${where} is absent and ${x.table} could not be proven empty (the probe failed, e.g. row-level security applies to this role)`,
        );
        continue;
      }
      if (populated && !allow)
        refused.push(
          `${where} is absent and table ${x.table} is not empty; a blocking CREATE INDEX on a populated table is refused`,
        );
    }
    if (refused.length > before)
      packets.add(ADOPTABLE_INDEX_STEPS[step.name]?.packet ?? "see the runbook");
  }
  if (refused.length)
    throw guardError(
      "index_prebuild_required",
      `${refused.join("; ")}. Prebuild each absent index out of band with CREATE INDEX CONCURRENTLY (${[...packets].join("; ")}), then rerun: the step adopts it. Nothing was written. HOOPDB_ALLOW_BLOCKING_INDEX_BUILD=true is for non-production databases only (the release and owner-apply profiles cannot set it); see the runbook`,
    );
}

/**
 * Read-only existence probe with row_security off (an error, never an empty answer, if RLS
 * would hide rows). Session-level set and restore, so it works both inside the release
 * plan's READ ONLY transaction and on the migrator's autocommit connection. Fails closed:
 * if row_security is not observably off for the probe itself, the table counts as populated.
 */
async function tablePopulated(client: GuardClient, table: string): Promise<boolean> {
  if (!/^sessions\.[a-z_][a-z0-9_]*$/.test(table)) throw new Error(`unexpected table name ${table}`);
  const prior = (
    await client.query<{ v: string }>("SELECT current_setting('row_security') AS v")
  ).rows[0]?.v;
  if (prior === undefined) throw new Error("row_security unreadable");
  await client.query("SELECT set_config('row_security', 'off', false)");
  try {
    const row = (
      await client.query<{ off: boolean; populated: boolean }>(
        `SELECT current_setting('row_security') = 'off' AS off, EXISTS (SELECT 1 FROM ${table} LIMIT 1) AS populated`,
      )
    ).rows[0];
    if (!row?.off) return true; // can't prove RLS off: fail closed
    return Boolean(row.populated);
  } finally {
    try {
      await client.query("SELECT set_config('row_security', $1, false)", [prior]);
    } catch {
      // aborted transaction: its rollback restores the setting
    }
  }
}

/**
 * Refuses, before any write, unless the database is either empty of this migration
 * set or exactly a ledgered prefix of each migration lane. Upstream and 96Bulls are
 * independent append-only lanes: a later upstream release must remain deployable after
 * an earlier image has already recorded the then-current 96Bulls prefix.
 *   ledger_unknown_step   the ledger names a schema step this image doesn't have;
 *   ledger_gap            one lane isn't a contiguous prefix of its ordered steps;
 *   migration_changed     a ledgered step's file changed;
 *   unledgered_schema     an object that an unledgered step creates already exists.
 * RETAINED_BY_ROLLBACK names the objects a step's own rollback keeps; they never count. The other exception is ADOPTABLE_INDEXES: a declared index built out of band, exact,
 * valid and ready, is accepted for its step (the step adopts it). A step that also
 * replaces functions (ADOPTABLE_INDEX_STEPS) keeps its body sentinel; that sentinel is only
 * set aside when the step declares exactBodies and every one is live byte-identical to the
 * step file's own body with the declared attributes (exactBodiesLive).
 * Nothing is ever imported into, or marked in, the ledger.
 */
export async function sequencePreflight(
  client: GuardClient,
  schemaSteps: GuardStep[],
  ledger: Map<string, string>,
): Promise<void> {
  const names = schemaSteps.map((s) => s.name);
  const known = new Set(names);
  const isSchema = (n: string) =>
    n.startsWith("upstream:") || n.startsWith("96bulls:");
  const unknown = [...ledger.keys()]
    .filter((n) => isSchema(n) && !known.has(n))
    .sort();
  if (unknown.length)
    throw guardError(
      "ledger_unknown_step",
      `the ledger records ${unknown.join(", ")}, which this image doesn't have; nothing is marked, see the runbook decision point`,
    );
  const lanes = ["upstream:", "96bulls:"] as const;
  const laneNames = (lane: (typeof lanes)[number]) =>
    names.filter((name) => name.startsWith(lane));
  const recordedUpstream = laneNames("upstream:").filter((name) =>
    ledger.has(name),
  );
  const recordedBulls = laneNames("96bulls:").filter((name) =>
    ledger.has(name),
  );
  // Every historical image placed the upstream lane before the 96Bulls lane. A lone
  // 96Bulls row therefore cannot be a legitimate old prefix and remains fail-closed.
  if (recordedBulls.length > 0 && recordedUpstream.length === 0)
    throw guardError(
      "ledger_gap",
      `${recordedBulls[0]} is recorded without any upstream migration; nothing is marked, see the runbook decision point`,
    );
  const sql = await Promise.all(
    schemaSteps.map((s) => readFile(s.path, "utf8")),
  );
  const fileSha = new Map(
    names.map((n, i) => [n, createHash("sha256").update(sql[i]!).digest("hex")] as const),
  );
  for (const lane of lanes) {
    // A reviewed late insertion (MIGRATION_LATE_INSERTIONS) may be missing from an older
    // image's prefix; it is applied in order like any pending step.
    const late = lateInsertionsAllowed(laneNames(lane), ledger, (n) => fileSha.get(n));
    const ordered = laneNames(lane).filter((n) => !late.has(n));
    let k = 0;
    while (k < ordered.length && ledger.has(ordered[k]!)) k++;
    const beyond = ordered.slice(k).find((name) => ledger.has(name));
    if (beyond)
      throw guardError(
        "ledger_gap",
        `${ordered[k]} is not recorded but ${beyond} is; ${lane.slice(0, -1)} migrations must be one contiguous prefix, nothing is marked, see the runbook decision point`,
      );
  }
  for (let i = 0; i < names.length; i++) {
    if (!ledger.has(names[i]!)) continue;
    const sha = fileSha.get(names[i]!)!;
    if (!migrationChecksumMatches(names[i]!, ledger.get(names[i]!)!, sha))
      throw guardError(
        "migration_changed",
        `migration ${names[i]} changed after it was applied; add a new migration instead`,
      );
  }
  const seen = new Set<string>();
  for (let i = 0; i < names.length; i++) {
    if (!ledger.has(names[i]!)) continue;
    for (const o of inventoryOf(sql[i]!)) seen.add(key(o));
  }
  const found: string[] = [];
  for (let i = 0; i < names.length; i++) {
    if (ledger.has(names[i]!)) continue;
    const inventory = inventoryOf(sql[i]!);
    for (const o of inventory) {
      const id = key(o);
      if (seen.has(id)) continue;
      seen.add(id);
      // An object this step's own rollback keeps (RETAINED_BY_ROLLBACK): the step re-adopts and re-verifies it.
      if (RETAINED_BY_ROLLBACK[names[i]!]?.includes(id)) continue;
      if (
        (await exists(client, o)) &&
        !(o.kind === "index" &&
          (await adoptableIndex(client, names[i]!, inventory, o.name)))
      )
        found.push(
          `${o.kind} ${o.name}${o.on ? ` on ${o.on}` : ""} (${names[i]})${
            o.kind === "index" ? await adoptableIndexReason(client, names[i]!, o.name) : ""
          }`,
        );
    }
  }
  // Per-step catalog sentinels: they see ALTER-only and replacement steps too.
  for (let i = 0; i < names.length; i++) {
    if (ledger.has(names[i]!)) continue;
    const sentinel = schemaSteps[i]!.sentinel ?? MIGRATION_SENTINELS[names[i]!];
    if (!sentinel)
      throw guardError(
        "sentinel_missing",
        `${names[i]} has no catalog sentinel (src/hoopdb/migration-sentinels.ts); refusing`,
      );
    let applied: boolean;
    try {
      applied = Boolean(
        (await client.query<{ applied: boolean }>(sentinel.sql)).rows[0]
          ?.applied,
      );
    } catch {
      applied = true; // can't look: fail closed, as if the step had run
    }
    // An index-only adoptable step's sentinel is its declared indexes: accepted only when every one
    // is adoptable. A step that creates or replaces functions has a function sentinel, never overridden
    // by index adoption; only declared replacement exactBodies may set that sentinel aside.
    const declared = ADOPTABLE_INDEXES[names[i]!];
    const replacesFunctions = (ADOPTABLE_INDEX_STEPS[names[i]!]?.replaces.length ?? 0) > 0;
    const createsFunctions = (ADOPTABLE_INDEX_STEPS[names[i]!]?.creates?.length ?? 0) > 0;
    if (applied && declared?.length && !replacesFunctions && !createsFunctions) {
      const inventory = inventoryOf(sql[i]!);
      let all = true;
      for (const d of declared)
        if (!(await adoptableIndex(client, names[i]!, inventory, d.name))) all = false;
      if (all) applied = false;
    }
    const exact = ADOPTABLE_INDEX_STEPS[names[i]!]?.exactBodies;
    if (applied && replacesFunctions && exact?.length && (await exactBodiesLive(client, sql[i]!, exact)))
      applied = false;
    if (applied) found.push(`sentinel ${sentinel.evidence} (${names[i]})`);
  }
  if (found.length)
    throw guardError(
      "unledgered_schema",
      `objects of unrecorded migrations already exist: ${found.slice(0, 5).join("; ")}${found.length > 5 ? `; and ${found.length - 5} more` : ""}. Nothing is imported or marked, see the runbook decision point`,
    );
}

/**
 * The text between a step file's `AS $tag$` and the closing `$tag$`, exactly as PostgreSQL stores it in
 * prosrc; null unless the tag occurs exactly twice and the first is `AS $tag$`.
 */
export function dollarQuotedBody(sql: string, tag: string): string | null {
  const quote = `$${tag}$`;
  const parts = sql.split(quote);
  if (parts.length !== 3 || !/\bAS\s+$/.test(parts[0]!)) return null;
  return parts[1]!;
}

/**
 * Exact-body adoption (ADOPTABLE_INDEX_STEPS[step].exactBodies): true only when every declared function
 * is live with the step file's own body, byte for byte, and the declared attributes. Any error, missing
 * function or unparsable body is false (the caller keeps refusing).
 */
export async function exactBodiesLive(
  client: GuardClient,
  stepSql: string,
  bodies: readonly ExactBody[],
): Promise<boolean> {
  for (const b of bodies) {
    const body = dollarQuotedBody(stepSql, b.tag);
    if (body === null) return false;
    try {
      const ok = (
        await client.query<{ ok: boolean }>(
          `SELECT (p.prosrc = $2 AND p.prosecdef AND p.provolatile = 's'
                   AND p.prolang = (SELECT oid FROM pg_language WHERE lanname = 'plpgsql')
                   AND p.proconfig IS NOT DISTINCT FROM ARRAY[$3::text]
                   AND p.proowner = (SELECT oid FROM pg_roles WHERE rolname = current_user)) AS ok
             FROM pg_proc p WHERE p.oid = to_regprocedure($1)`,
          [b.fn, body, b.config],
        )
      ).rows[0]?.ok;
      if (ok !== true) return false;
    } catch {
      return false;
    }
  }
  return true;
}

// ---------------------------------------------------------------------------
// Durable function boundary (activation gate)
// ---------------------------------------------------------------------------

/**
 * Event-trigger mode (supabase only): the reviewed trigger installed by
 * supabase/bootstrap/hoopdb_sessions_function_boundary_supabase.sql. The gate verifies it
 * by its full catalog definition against these frozen constants, never by name alone.
 */
export const SESSIONS_FUNCTION_EVENT_TRIGGER = "hoopdb_sessions_function_boundary";
export const SESSIONS_FUNCTION_EVENT_TRIGGER_FUNCTION =
  "hoopdb_boundary.sessions_function_boundary()";
export const SESSIONS_FUNCTION_EVENT_TRIGGER_SCHEMA = "hoopdb_boundary";
/** The exact tag set (sorted): every command that can create a routine or change its ACL, owner or security. */
export const SESSIONS_FUNCTION_EVENT_TRIGGER_TAGS: readonly string[] =
  Object.freeze([
    "ALTER AGGREGATE",
    "ALTER DEFAULT PRIVILEGES",
    "ALTER EXTENSION",
    "ALTER FUNCTION",
    "ALTER PROCEDURE",
    "ALTER ROUTINE",
    "ALTER SCHEMA",
    "CREATE AGGREGATE",
    "CREATE EXTENSION",
    "CREATE FUNCTION",
    "CREATE PROCEDURE",
    "CREATE TYPE",
    "GRANT",
    "REVOKE",
  ]);
/**
 * sha256 (hex) of the trigger function's prosrc with its one variable part, the runtime
 * role literal (`v_runtime text := '<role>';`), put back to the placeholder
 * `__RUNTIME_ROLE__`: exactly the reviewed body in the bootstrap file.
 */
export const SESSIONS_FUNCTION_EVENT_TRIGGER_PROSRC_SHA256 =
  "6ea40b581e0253eff292a16d97d79ee3c5d40ace502c898321d5896a12bcc1f6";
export const SESSIONS_FUNCTION_EVENT_TRIGGER_PROCONFIG: readonly string[] =
  Object.freeze(["search_path=pg_catalog, pg_temp"]);
const RUNTIME_LITERAL = /v_runtime text := '([a-z_][a-z0-9_]{0,62})';/g;
/** The runtime role written into a trigger body, and the body normalized back to the reviewed text. */
export function normalizeEventTriggerBody(prosrc: string): {
  runtimeRole: string | null;
  sha256: string;
} {
  const found = [...prosrc.matchAll(RUNTIME_LITERAL)];
  const normalized =
    found.length === 1
      ? prosrc.replace(RUNTIME_LITERAL, "v_runtime text := '__RUNTIME_ROLE__';")
      : prosrc;
  return {
    runtimeRole: found.length === 1 ? found[0]![1]! : null,
    sha256: createHash("sha256").update(normalized).digest("hex"),
  };
}

/** The event trigger's catalog definition as the gate read it. Names, booleans and hashes only. */
export interface EventTriggerEvidence {
  name: string;
  present: boolean;
  event: string | null;
  tags: string[];
  tags_exact: boolean;
  enabled: string | null;
  enabled_ok: boolean;
  owner: string | null;
  owner_is_migration_owner: boolean;
  function: string | null;
  function_is_reviewed: boolean;
  function_owner: string | null;
  function_owner_is_migration_owner: boolean;
  schema_owner_is_migration_owner: boolean;
  prosrc_sha256: string | null;
  prosrc_exact: boolean;
  proconfig: string[];
  proconfig_exact: boolean;
  security_definer: boolean | null;
  volatility: string | null;
  language: string | null;
  returns: string | null;
  function_acl: string[];
  function_public_execute: boolean;
  /** The runtime role written into the body (allowed on RUNTIME_APPLICATION_FUNCTIONS); must equal HOOPDB_RUNTIME_ROLE. */
  runtime_role_setting: string | null;
  runtime_role_setting_matches: boolean;
  /** Schema hoopdb_boundary is owned by the migration owner and grants nobody else anything. */
  schema_private: boolean;
  verified: boolean;
}

/** Every other event trigger in the database (informational; final-state checks still apply). */
export interface OtherEventTrigger {
  name: string;
  event: string;
  enabled: string;
  owner: string;
  function: string;
}
export type FunctionBoundaryMode = "global-default-revoke" | "event-trigger";

/**
 * SQL (role oid as $1): the role's GLOBAL function default (pg_default_acl, defaclnamespace
 * = 0, defaclobjtype 'f') normalized as sorted "<self>|PUBLIC|role:PRIVILEGE[*]" entries
 * ("*" = grant option). No row means PostgreSQL's built-in default, reported as
 * ["<built-in>"] (owner and PUBLIC EXECUTE).
 */
const FUNCTION_DEFAULT_ROW_SQL = `coalesce((
    SELECT coalesce((SELECT array_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' WHEN a.grantee = $1::oid THEN '<self>' ELSE (SELECT rolname FROM pg_roles WHERE oid = a.grantee) END
                     || ':' || a.privilege_type || CASE WHEN a.is_grantable THEN '*' ELSE '' END ORDER BY 1)
      FROM aclexplode(d.defaclacl) a), '{}'::text[])
      FROM pg_default_acl d
     WHERE d.defaclrole = $1::oid AND d.defaclnamespace = 0 AND d.defaclobjtype = 'f'), ARRAY['<built-in>'])`;
/** The only exact-safe global function default: the role's own EXECUTE, no grant option, nothing else. */
export const EXACT_SAFE_FUNCTION_DEFAULT = ["<self>:EXECUTE"];

/**
 * Supabase platform superusers: the platform's trust root, which the migrator cannot
 * constrain (Supabase's postgres is not a superuser and cannot alter their defaults).
 * Fixed and code-reviewed; no environment variable changes it. Keep it minimal; add a
 * name only with a Supabase docs citation.
 *   supabase_admin: "An internal role Supabase uses for administrative tasks, such as
 *   running upgrades and automations."
 *   (https://supabase.com/docs/guides/database/postgres/roles)
 * A listed role is excluded from creator coverage ONLY in supabase mode AND only when
 * pg_roles.rolsuper is true at gate time; never the migration owner. A listed name that is
 * not a superuser, or any other superuser, stays covered.
 */
export const SUPABASE_PLATFORM_SUPERUSERS: readonly string[] = Object.freeze([
  "supabase_admin",
]);

/**
 * Google documents cloudsqladmin as a Cloud SQL system user with database superuser
 * privileges that customers cannot delete or modify. It is excluded only in cloudsql
 * mode, only while the catalog still marks it SUPERUSER, and never when it is the
 * migration owner. No environment variable can extend this list.
 * https://cloud.google.com/sql/docs/postgres/users#system-users
 */
export const CLOUDSQL_PLATFORM_SUPERUSERS: readonly string[] = Object.freeze([
  "cloudsqladmin",
]);

/**
 * AWS documents rdsadmin as the RDS for PostgreSQL internal role that performs the
 * management tasks a superuser would perform on standalone PostgreSQL; customers (the
 * rds_superuser master included) cannot log in as it or alter its default privileges.
 * Its catalog shape on a real instance is a live gate (runbooks/
 * session-directory-search-worker-bootstrap.md, "Amazon RDS for PostgreSQL").
 * Excluded only in rds mode, only while the catalog marks it SUPERUSER, and never when it
 * is the migration owner. Aurora is NOT covered by this list until separately proven.
 * https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Appendix.PostgreSQL.CommonDBATasks.Roles.html
 */
export const RDS_PLATFORM_SUPERUSERS: readonly string[] = Object.freeze([
  "rdsadmin",
]);

/** A fixed provider platform superuser excluded from creator coverage, with its attributes. */
export interface ExcludedPlatformSuperuser {
  role: string;
  rolsuper: boolean;
  rolinherit: boolean;
  rolcreaterole: boolean;
  rolcreatedb: boolean;
  rolcanlogin: boolean;
  rolreplication: boolean;
  rolbypassrls: boolean;
  function_default: string[];
}

/** One role able to create functions in sessions, with its global function default. Names and booleans only. */
export interface SessionsCreator {
  role: string;
  superuser: boolean;
  is_migration_owner: boolean;
  function_default: string[];
  function_default_exact: boolean;
}

/** Names and booleans only. */
export interface FunctionBoundaryEvidence {
  migration_owner: string;
  /**
   * (B) is false by design in this repository: the search Worker's RPCs are called
   * through PostgREST with Content-Profile sessions (src/proof/aws/checks.ts, #73), so
   * sessions is an exposed schema, and authenticated and service_role hold USAGE on it.
   */
  sessions_unexposed_and_no_untrusted_usage: false;
  /** The migration owner's global function default, normalized; exact-safe only if EXACT_SAFE_FUNCTION_DEFAULT. */
  owner_function_default: string[];
  owner_function_default_exact: boolean;
  /**
   * Pre-creation creator coverage: every role with effective CREATE on schema sessions
   * (has_schema_privilege, membership included, superusers included); before sessions
   * exists, the migration owner and every superuser. Each must have an exact-safe global
   * function default, or a function it creates later would be PUBLIC-executable.
   */
  sessions_create_roles: SessionsCreator[];
  sessions_create_roles_covered: boolean;
  /**
   * The HOOPDB_DB_MODE the gate ran under ("unspecified" for --activation-check without
   * it: full coverage). Only provider-specific modes exclude their fixed platform
   * superusers.
   */
  db_mode: "local" | "selfhosted" | "cloudsql" | "supabase" | "rds" | "unspecified";
  /**
   * Provider mode only: CREATE-capable roles left out of sessions_create_roles because
   * the catalog shows rolsuper AND the name is in that provider's fixed platform list.
   * Always empty in local, selfhosted and unspecified modes.
   */
  excluded_platform_superusers: ExcludedPlatformSuperuser[];
  /**
   * Schema-scoped function defaults IN sessions (any role) that grant anyone other than
   * the defining role, as "role>grantee:PRIVILEGE[*]". They add to the global default, so
   * any entry makes future sessions functions executable by that grantee: must be empty.
   */
  sessions_schema_function_defaults: string[];
  /** Every existing sessions function is owned by the migration owner. */
  sessions_functions_owned_by_owner: boolean;
  event_trigger_present: boolean;
  /** Event-trigger mode: the reviewed trigger's full catalog definition. */
  event_trigger: EventTriggerEvidence;
  other_event_triggers: OtherEventTrigger[];
  mode: FunctionBoundaryMode | "none";
  satisfied: boolean;
}

/**
 * PostgreSQL gives every new function PUBLIC EXECUTE by built-in default, and a
 * per-schema ALTER DEFAULT PRIVILEGES cannot revoke that. So a function created in
 * sessions after a migrate, outside the migrator, is directly invocable by any role with
 * USAGE on sessions (authenticated, service_role, and through PostgREST RPC) until the
 * next migrate's revoke, unless its creator's global function default is exact-safe.
 * The migrator's function-boundary gate (and --activation-check) therefore requires the
 * mode the deployment selects (HOOPDB_FUNCTION_BOUNDARY_MODE, configuration, not a human
 * sign-off) to be proven by the catalog. It applies outside local mode; only
 * explicit local mode is ungated:
 *   "global-default-revoke": every sessions creator, the migration owner included, has
 *       a global function default of exactly {<self>:EXECUTE} (no other grantee, no grant
 *       option). Installed in selfhosted by the privileged
 *       supabase/bootstrap/hoopdb_function_default_revoke.sql (the database is dedicated
 *       to HoopDb). On Supabase the owner is postgres, so the operator decides (#98).
 *   "event-trigger" (supabase mode only): the reviewed ddl_command_end trigger
 *       (SESSIONS_FUNCTION_EVENT_TRIGGER) must match every frozen constant above (event,
 *       exact tags, enabled O/A, owner = migration owner, function identity, owner,
 *       prosrc sha256, proconfig, SECURITY INVOKER, volatility, language, not
 *       PUBLIC-executable). The migration owner is covered by the trigger instead of its
 *       global default; every other creator still needs an exact default. Other event
 *       triggers are reported: any DDL they run fires the reviewed trigger too, and the
 *       live gate keeps refusing PUBLIC-executable sessions functions.
 * (B) cannot be claimed here (see the evidence field). Follow-up: a dedicated sessions
 * object owner, which needs an ownership transfer of live objects (activation dossier #98).
 */
export async function functionBoundaryEvidence(
  client: GuardClient,
  mode: FunctionBoundaryMode | undefined,
  dbMode: "local" | "selfhosted" | "cloudsql" | "supabase" | "rds" | undefined = undefined,
  runtimeRole: string | undefined = undefined,
): Promise<FunctionBoundaryEvidence> {
  const head = (
    await client.query<{
      owner: string;
      owner_oid: number;
      event_trigger: boolean;
      owned: boolean;
      sessions: boolean;
    }>(
      `SELECT current_user AS owner, (SELECT oid::int FROM pg_roles WHERE rolname = current_user) AS owner_oid,
              EXISTS (SELECT 1 FROM pg_event_trigger WHERE evtname = $1) AS event_trigger,
              NOT EXISTS (SELECT 1 FROM pg_proc p
                           WHERE p.pronamespace = coalesce(to_regnamespace('sessions')::oid, 0)
                             AND p.proowner <> (SELECT oid FROM pg_roles WHERE rolname = current_user)) AS owned,
              to_regnamespace('sessions') IS NOT NULL AS sessions`,
      [SESSIONS_FUNCTION_EVENT_TRIGGER],
    )
  ).rows[0]!;
  const roles = (
    await client.query<{
      oid: number;
      rolname: string;
      rolsuper: boolean;
      rolinherit: boolean;
      rolcreaterole: boolean;
      rolcreatedb: boolean;
      rolcanlogin: boolean;
      rolreplication: boolean;
      rolbypassrls: boolean;
    }>(
      `SELECT oid::int AS oid, rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolreplication, rolbypassrls
         FROM pg_roles WHERE ${head.sessions ? "has_schema_privilege(oid, 'sessions', 'CREATE')" : "rolsuper OR rolname = current_user"}
        ORDER BY rolname`,
    )
  ).rows;
  const defaultOf = async (oid: number) =>
    (
      await client.query<{ d: string[] }>(
        `SELECT ${FUNCTION_DEFAULT_ROW_SQL} AS d`,
        [oid],
      )
    ).rows[0]!.d;
  const exact = (d: string[]) =>
    JSON.stringify(d) === JSON.stringify(EXACT_SAFE_FUNCTION_DEFAULT);
  const creators: SessionsCreator[] = [];
  const excluded: ExcludedPlatformSuperuser[] = [];
  for (const r of roles) {
    const d = await defaultOf(r.oid);
    const providerSuperusers =
      dbMode === "supabase"
        ? SUPABASE_PLATFORM_SUPERUSERS
        : dbMode === "cloudsql"
          ? CLOUDSQL_PLATFORM_SUPERUSERS
          : dbMode === "rds"
            ? RDS_PLATFORM_SUPERUSERS
            : [];
    if (
      providerSuperusers.length > 0 &&
      r.rolsuper === true &&
      r.oid !== head.owner_oid &&
      providerSuperusers.includes(r.rolname)
    ) {
      excluded.push({
        role: r.rolname,
        rolsuper: r.rolsuper,
        rolinherit: r.rolinherit,
        rolcreaterole: r.rolcreaterole,
        rolcreatedb: r.rolcreatedb,
        rolcanlogin: r.rolcanlogin,
        rolreplication: r.rolreplication,
        rolbypassrls: r.rolbypassrls,
        function_default: d,
      });
      continue;
    }
    creators.push({
      role: r.rolname,
      superuser: r.rolsuper,
      is_migration_owner: r.oid === head.owner_oid,
      function_default: d,
      function_default_exact: exact(d),
    });
  }
  const ownerDefault = await defaultOf(head.owner_oid);
  const schemaDefaults = (
    await client.query<{ e: string }>(
      `SELECT r.rolname || '>' || CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE (SELECT rolname FROM pg_roles WHERE oid = a.grantee) END
              || ':' || a.privilege_type || CASE WHEN a.is_grantable THEN '*' ELSE '' END AS e
         FROM pg_default_acl d JOIN pg_roles r ON r.oid = d.defaclrole, aclexplode(d.defaclacl) a
        WHERE d.defaclnamespace = coalesce(to_regnamespace('sessions')::oid, 0) AND d.defaclnamespace <> 0
          AND d.defaclobjtype = 'f' AND a.grantee <> d.defaclrole
        ORDER BY 1`,
    )
  ).rows.map((x) => x.e);
  const et = await eventTriggerEvidence(client, head.owner_oid, runtimeRole);
  const others = (
    await client.query<OtherEventTrigger>(
      `SELECT e.evtname AS name, e.evtevent AS event, e.evtenabled::text AS enabled,
              (SELECT rolname FROM pg_roles WHERE oid = e.evtowner) AS owner, e.evtfoid::regprocedure::text AS function
         FROM pg_event_trigger e WHERE e.evtname <> $1 ORDER BY 1`,
      [SESSIONS_FUNCTION_EVENT_TRIGGER],
    )
  ).rows;
  // In event-trigger mode the trigger covers the migration owner; every other creator
  // still needs its own exact global default (supautils skips the trigger for
  // superusers and reserved roles, and other roles are aborted only after the fact).
  const eventTriggerMode = mode === "event-trigger" && dbMode === "supabase";
  const covered =
    creators.length > 0 &&
    creators.every(
      (c) =>
        c.function_default_exact || (eventTriggerMode && c.is_migration_owner),
    );
  const satisfied =
    (mode === "global-default-revoke"
      ? exact(ownerDefault)
      : eventTriggerMode && et.verified) &&
    covered &&
    schemaDefaults.length === 0 &&
    head.owned;
  return {
    migration_owner: head.owner,
    sessions_unexposed_and_no_untrusted_usage: false,
    owner_function_default: ownerDefault,
    owner_function_default_exact: exact(ownerDefault),
    sessions_create_roles: creators,
    sessions_create_roles_covered: covered,
    db_mode: dbMode ?? "unspecified",
    excluded_platform_superusers: excluded,
    sessions_schema_function_defaults: schemaDefaults,
    sessions_functions_owned_by_owner: head.owned,
    event_trigger_present: head.event_trigger,
    event_trigger: et,
    other_event_triggers: others,
    mode: mode ?? "none",
    satisfied,
  };
}

/** The reviewed event trigger's catalog definition, compared with the frozen constants. */
export async function eventTriggerEvidence(
  client: GuardClient,
  ownerOid: number,
  runtimeRole: string | undefined,
): Promise<EventTriggerEvidence> {
  const r = (
    await client.query<{
      present: boolean;
      event: string | null;
      tags: string[] | null;
      enabled: string | null;
      owner: string | null;
      owner_ok: boolean | null;
      function: string | null;
      function_ok: boolean | null;
      function_owner: string | null;
      function_owner_ok: boolean | null;
      schema_owner_ok: boolean | null;
      prosrc: string | null;
      proconfig: string[] | null;
      security_definer: boolean | null;
      volatility: string | null;
      language: string | null;
      returns: string | null;
      function_acl: string[] | null;
      function_public_execute: boolean | null;
      schema_private: boolean | null;
    }>(
      `SELECT e.oid IS NOT NULL AS present, e.evtevent AS event,
              (SELECT array_agg(t ORDER BY t) FROM unnest(e.evttags) t) AS tags,
              e.evtenabled::text AS enabled,
              (SELECT rolname FROM pg_roles WHERE oid = e.evtowner) AS owner,
              e.evtowner = $2::oid AS owner_ok,
              e.evtfoid::regprocedure::text AS function,
              e.evtfoid = to_regprocedure($3) AS function_ok,
              (SELECT rolname FROM pg_roles WHERE oid = p.proowner) AS function_owner,
              p.proowner = $2::oid AS function_owner_ok,
              (SELECT n.nspowner = $2::oid FROM pg_namespace n WHERE n.nspname = $4) AS schema_owner_ok,
              p.prosrc,
              p.proconfig, p.prosecdef AS security_definer, p.provolatile::text AS volatility,
              (SELECT lanname FROM pg_language WHERE oid = p.prolang) AS language,
              p.prorettype::regtype::text AS returns,
              CASE WHEN p.oid IS NULL THEN NULL WHEN p.proacl IS NULL THEN ARRAY['<default>'] ELSE (
                SELECT array_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' WHEN a.grantee = p.proowner THEN '<owner>' ELSE (SELECT rolname FROM pg_roles WHERE oid = a.grantee) END
                                 || ':' || a.privilege_type || CASE WHEN a.is_grantable THEN '*' ELSE '' END ORDER BY 1)
                  FROM aclexplode(p.proacl) a) END AS function_acl,
              CASE WHEN p.oid IS NULL THEN NULL ELSE (p.proacl IS NULL OR EXISTS (SELECT 1 FROM aclexplode(p.proacl) a WHERE a.grantee = 0)) END AS function_public_execute,
              (SELECT n.nspowner = $2::oid
                      AND (n.nspacl IS NULL OR NOT EXISTS (SELECT 1 FROM aclexplode(n.nspacl) a WHERE a.grantee <> n.nspowner))
                 FROM pg_namespace n WHERE n.nspname = $4) AS schema_private
         FROM (SELECT 1) one
         LEFT JOIN pg_event_trigger e ON e.evtname = $1
         LEFT JOIN pg_proc p ON p.oid = e.evtfoid`,
      [
        SESSIONS_FUNCTION_EVENT_TRIGGER,
        ownerOid,
        SESSIONS_FUNCTION_EVENT_TRIGGER_FUNCTION,
        SESSIONS_FUNCTION_EVENT_TRIGGER_SCHEMA,
      ],
    )
  ).rows[0]!;
  // Sorted here, not in SQL: the comparison must not depend on the database collation.
  const tags = [...(r.tags ?? [])].sort();
  const proconfig = r.proconfig ?? [];
  const body = r.prosrc === null ? null : normalizeEventTriggerBody(r.prosrc);
  const runtimeSetting = body?.runtimeRole ?? null;
  const e = {
    name: SESSIONS_FUNCTION_EVENT_TRIGGER,
    present: r.present === true,
    event: r.event,
    tags,
    tags_exact:
      JSON.stringify(tags) ===
      JSON.stringify([...SESSIONS_FUNCTION_EVENT_TRIGGER_TAGS].sort()),
    enabled: r.enabled,
    // Exactly ALWAYS: an origin (O) trigger is skipped in replica mode.
    enabled_ok: r.enabled === "A",
    owner: r.owner,
    owner_is_migration_owner: r.owner_ok === true,
    function: r.function,
    function_is_reviewed: r.function_ok === true,
    function_owner: r.function_owner,
    function_owner_is_migration_owner: r.function_owner_ok === true,
    schema_owner_is_migration_owner: r.schema_owner_ok === true,
    prosrc_sha256: body?.sha256 ?? null,
    prosrc_exact: body?.sha256 === SESSIONS_FUNCTION_EVENT_TRIGGER_PROSRC_SHA256,
    proconfig,
    proconfig_exact:
      JSON.stringify(proconfig) ===
      JSON.stringify(SESSIONS_FUNCTION_EVENT_TRIGGER_PROCONFIG),
    security_definer: r.security_definer,
    volatility: r.volatility,
    language: r.language,
    returns: r.returns,
    function_acl: r.function_acl ?? [],
    function_public_execute: r.function_public_execute !== false,
    runtime_role_setting: runtimeSetting,
    runtime_role_setting_matches:
      runtimeSetting !== null && runtimeSetting === runtimeRole,
    schema_private: r.schema_private === true,
  };
  const verified =
    e.present &&
    e.event === "ddl_command_end" &&
    e.tags_exact &&
    e.enabled_ok &&
    e.owner_is_migration_owner &&
    e.function_is_reviewed &&
    e.function_owner_is_migration_owner &&
    e.schema_owner_is_migration_owner &&
    e.prosrc_exact &&
    e.proconfig_exact &&
    e.security_definer === false &&
    e.volatility === "v" &&
    e.language === "plpgsql" &&
    e.returns === "event_trigger" &&
    !e.function_public_execute &&
    e.runtime_role_setting_matches &&
    e.schema_private;
  return { ...e, verified };
}

/** The committed ACL manifest (src/hoopdb/sessions-function-acl.json). */
export async function sessionsFunctionAclManifest(): Promise<
  Record<string, string[]>
> {
  return (
    JSON.parse(
      await readFile(new URL("./sessions-function-acl.json", import.meta.url), "utf8"),
    ) as { functions: Record<string, string[]> }
  ).functions;
}

/**
 * Run-time exact-manifest check (every non-local migrate, inside the validation
 * transaction, after the runtime application ACL is installed): every sessions
 * function's ACL must equal the manifest, plus `<runtime role>:EXECUTE` on
 * RUNTIME_APPLICATION_FUNCTIONS. Returns the differences (empty when exact).
 * `heldSql` (release target with held steps): the manifest is scoped to the prefix
 * by dropping only the entries a held step creates and the catalog does not have yet.
 */
export async function sessionsFunctionAclDrift(
  client: GuardClient,
  runtimeRole: string,
  heldSql: readonly string[] = [],
): Promise<string[]> {
  const manifest = await sessionsFunctionAclManifest();
  const runtimeFunctions = runtimeApplicationAclCatalog().functions;
  const actual = await sessionsFunctionAcl(client);
  // Release-target prefix scope (heldSql = the SQL of the held steps, empty for a full
  // tree): a manifest function is not expected only when it is ABSENT from the catalog
  // and a held step creates it (createdSessionsFunctions). Every function that exists
  // must still equal the full-tree manifest exactly, and any absent function no held
  // step creates is still missing, so the scope can only drop entries the held steps
  // will add; a held step that changes an existing function's ACL fails closed here.
  const heldCreates = createdSessionsFunctions(heldSql);
  const expected: Record<string, string[]> = Object.fromEntries(
    Object.entries(manifest)
      .filter(([fn]) => !(heldCreates.has(fn) && actual[fn] === undefined))
      .map(([fn, entries]) => [
        fn,
        runtimeFunctions.includes(fn)
          ? [...entries, `${runtimeRole}:EXECUTE`]
          : entries,
      ]),
  );
  const norm = (xs: string[] | undefined) => JSON.stringify([...(xs ?? [])].sort());
  const drift: string[] = [];
  for (const fn of new Set([...Object.keys(expected), ...Object.keys(actual)]))
    if (norm(expected[fn]) !== norm(actual[fn]))
      drift.push(
        `${fn}: ${actual[fn] ? actual[fn]!.join(",") : "missing"} (expected ${expected[fn] ? expected[fn]!.join(",") : "absent"})`,
      );
  return drift;
}

/** Type spellings PostgreSQL accepts in a signature, mapped to the regprocedure (format_type) spelling. */
const SIGNATURE_TYPE_ALIASES: Readonly<Record<string, string>> = Object.freeze({
  int: "integer", int4: "integer", int2: "smallint", int8: "bigint",
  bool: "boolean", float4: "real", float8: "double precision",
  varchar: "character varying", char: "character", decimal: "numeric",
  timestamptz: "timestamp with time zone", timestamp: "timestamp without time zone",
  timetz: "time with time zone", time: "time without time zone",
});
const MULTI_WORD_TYPES = new Set([
  "double precision", "character varying", "timestamp with time zone",
  "timestamp without time zone", "time with time zone", "time without time zone",
]);

/** Splits on commas outside parentheses. */
function splitTopLevel(s: string): string[] {
  const out: string[] = [];
  let depth = 0;
  let cur = "";
  for (const ch of s) {
    if (ch === "(") depth++;
    else if (ch === ")") depth--;
    if (ch === "," && depth === 0) {
      out.push(cur);
      cur = "";
    } else cur += ch;
  }
  if (cur.trim()) out.push(cur);
  return out;
}

/** One signature argument in regprocedure spelling: no mode, no name, canonical type name. */
function normalizeSignatureArg(raw: string): string {
  // A parameter default (`name type DEFAULT expr` or `name type = expr`) is not part of the signature. It is dropped
  // only when the default holds no quote or dollar quote: the comma split and the comment strip before it do not track
  // literals, so an argument that contains one is left as it is and matches no manifest key (under-credit, the safe
  // direction), never a shorter key that could name another overload.
  let a = raw.trim().replace(/\s+/g, " ");
  if (!/['$]/u.test(a)) a = a.replace(/\s+default\s[\s\S]*$/i, "").replace(/\s*=[\s\S]*$/, "");
  let array = "";
  while (a.endsWith("[]")) {
    array += "[]";
    a = a.slice(0, -2).trim();
  }
  let words = a.split(" ");
  if (words.length > 1 && /^(in|inout|variadic)$/.test(words[0]!)) words = words.slice(1);
  const typeOf = (w: string[]) => {
    const t = w.join(" ");
    return SIGNATURE_TYPE_ALIASES[t] ?? t;
  };
  let t = typeOf(words);
  // "p_name type": a leading argument name before a single- or known multi-word type.
  if (words.length > 1 && !MULTI_WORD_TYPES.has(t)) t = typeOf(words.slice(1));
  return t + array;
}

/**
 * The manifest key ("sessions.fn(type,type)", the oid::regprocedure::text spelling the
 * manifest uses) for a GRANT target, or null if it is not a schema-qualified sessions
 * function with an argument list.
 */
function normalizeGrantTarget(raw: string): string | null {
  const m = /^\s*([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)\s*\(([\s\S]*)\)\s*$/.exec(raw.replace(/"/g, ""));
  if (!m || m[1] !== "sessions") return null;
  const args = m[3]!.trim() ? splitTopLevel(m[3]!).map(normalizeSignatureArg) : [];
  return `${m[1]}.${m[2]}(${args.join(",")})`;
}

/**
 * Case folding as PostgreSQL applies it to unquoted identifiers in a UTF-8 database (downcase_identifier): ASCII A-Z
 * only. String.prototype.toLowerCase also folds non-ASCII letters (U+212A KELVIN SIGN becomes ASCII "k"), which would
 * turn a distinct role or function name into another object's key. A non-ASCII letter is left as it is, then fails
 * the ASCII identifier patterns (under-credit).
 */
export function pgFoldUnquoted(s: string): string {
  return s.replace(/[A-Z]+/gu, (c) => c.toLowerCase());
}

/**
 * SQL text with the CONTENT of every string literal ('...', E'...'), dollar-quoted string ($tag$...$tag$), quoted
 * identifier ("...") and comment (line comments and nested block comments) replaced by spaces. Literal and identifier delimiters are kept,
 * comments vanish. Offsets are unchanged. So a CREATE FUNCTION head written inside a literal or a function body is
 * not a declaration, and a quote inside a declaration's argument list is still visible to the ambiguity refusal.
 */
export function maskSqlLiterals(sql: string): string {
  const out: string[] = [];
  const n = sql.length;
  // As PostgreSQL's lexer (scan.l: ident_start/dolq_start [A-Za-z\\200-\\377_], ident_cont/dolq_cont adds 0-9): an
  // ASCII letter, _ or ANY non-ASCII character, then digits too. Combining marks, emoji, NBSP all count.
  const ident = (c: string | undefined) => c !== undefined && /[A-Za-z0-9_\u{80}-\u{10FFFF}]/u.test(c);
  const blank = (from: number, to: number) => { for (let k = from; k < to; k++) out.push(sql[k] === "\n" ? "\n" : " "); };
  let i = 0;
  while (i < n) {
    const c = sql[i]!, d = sql[i + 1];
    if (c === "-" && d === "-") { const e = sql.indexOf("\n", i); const end = e < 0 ? n : e; blank(i, end); i = end; continue; }
    if (c === "/" && d === "*") {
      let depth = 0, j = i;
      while (j < n) {
        if (sql[j] === "/" && sql[j + 1] === "*") { depth++; j += 2; continue; }
        if (sql[j] === "*" && sql[j + 1] === "/") { depth--; j += 2; if (depth === 0) break; continue; }
        j++;
      }
      blank(i, j); i = j; continue;
    }
    if (c === "'") {
      // E'...' (a single E/e prefix that is not part of an identifier) takes backslash escapes.
      const escapes = (sql[i - 1] === "E" || sql[i - 1] === "e") && !ident(sql[i - 2]);
      let j = i + 1;
      while (j < n) {
        if (escapes && sql[j] === "\\") { j += 2; continue; }
        if (sql[j] === "'") { if (sql[j + 1] === "'") { j += 2; continue; } break; }
        j++;
      }
      out.push("'"); blank(i + 1, Math.min(j, n)); if (j < n) out.push("'"); i = j + 1; continue;
    }
    if (c === '"') {
      let j = i + 1;
      while (j < n) { if (sql[j] === '"') { if (sql[j + 1] === '"') { j += 2; continue; } break; } j++; }
      out.push('"'); blank(i + 1, Math.min(j, n)); if (j < n) out.push('"'); i = j + 1; continue;
    }
    if (c === "$" && !ident(sql[i - 1])) {
      const tag = /^\$([A-Za-z_\u{80}-\u{10FFFF}][A-Za-z0-9_\u{80}-\u{10FFFF}]*)?\$/u.exec(sql.slice(i));
      if (tag) {
        const close = sql.indexOf(tag[0], i + tag[0].length);
        const end = close < 0 ? n : close + tag[0].length;
        out.push("$"); blank(i + 1, end - (close < 0 ? 0 : 1)); if (close >= 0) out.push("$"); i = end; continue;
      }
    }
    out.push(c); i++;
  }
  return out.join("");
}

/**
 * True only for the DO form whose every statement provably runs when the migration succeeds: one BEGIN ... END block
 * (an optional DECLARE section before it), no EXCEPTION handler, and no control flow except abort guards of the shape
 * `IF <condition> THEN RAISE EXCEPTION ...; END IF;` (they either abort the whole migration or fall through). Any other
 * IF, CASE, LOOP, WHILE, FOR, nested block, RETURN, EXIT, CONTINUE, ELSE or WHEN, including SQL that merely uses
 * those words, makes the DO unsupported: its grants are not credited (under-credit, the safe direction). The input is
 * already masked (no literal, nested body or comment content).
 */
function straightLineDo(maskedBody: string): boolean {
  let b = pgFoldUnquoted(maskedBody).replace(/\bif\b[^;]*?\bthen\s+raise\s+exception\b[^;]*;\s*end\s+if\s*;/gu, " ");
  b = b.replace(/^\s*(?:declare\b[\s\S]*?)?\bbegin\b/u, " ").replace(/\bend\s*;?\s*$/u, " ");
  if (b === pgFoldUnquoted(maskedBody)) return false;
  return !/\b(?:if|case|loop|while|for|foreach|begin|end|exception|return|exit|continue|else|elsif|when|perform\s+pg_sleep)\b/u.test(b);
}

/**
 * The text pendingExecuteGrants reads: maskSqlLiterals everywhere, except each top-level DO block's dollar-quoted body,
 * which is restored and masked on its own (its literals, nested dollar-quoted bodies and comments stay blank), so the
 * DO's own statements are visible and nothing inside them is (offsets unchanged). A top-level DO is one the masked text shows,
 * i.e. not itself inside a literal, a function body or a comment.
 */
export function grantVisibleText(sql: string): string {
  const masked = maskSqlLiterals(sql);
  const out = masked.split("");
  const doHead = /\bdo\s+(?:language\s+plpgsql\s+)?\$/giu;
  for (const m of masked.matchAll(doHead)) {
    const at = m.index! + m[0].length - 1;
    const tag = /^\$([A-Za-z_\u{80}-\u{10FFFF}][A-Za-z0-9_\u{80}-\u{10FFFF}]*)?\$/u.exec(sql.slice(at));
    if (!tag) continue;
    const close = sql.indexOf(tag[0], at + tag[0].length);
    if (close < 0) continue;
    // The DO's own statements, with its literals, nested dollar-quoted bodies (a CREATE FUNCTION inside the DO) and
    // comments masked again. Its GRANTs are visible only if the DO is the supported straight-line form.
    const body = maskSqlLiterals(sql.slice(at + tag[0].length, close));
    if (!straightLineDo(body)) continue;
    for (let k = 0; k < body.length; k++) out[at + tag[0].length + k] = body[k]!;
  }
  return out.join("");
}

/**
 * The manifest keys ("sessions.fn(type,...)") of the sessions functions the given SQL
 * creates with a literal `CREATE [OR REPLACE] FUNCTION sessions.fn(args)`. Argument
 * lists are matched with balanced parentheses and normalized like pendingExecuteGrants
 * (a parameter DEFAULT is dropped: it is not part of the signature). A header whose
 * argument list holds any quote (a quoted identifier, a string or dollar-quoted literal)
 * is skipped entirely: the scan does not track quoting and may have closed early. That,
 * and an argument list it cannot normalize (OUT, dynamic SQL), under-credits: the safe
 * direction, never another overload's key. Operationally, a future held migration that
 * declares a quoted parameter name or a literal default therefore fails closed
 * (function_acl_drift) until this parser tracks quoting.
 */
export function createdSessionsFunctions(sql: readonly string[]): Set<string> {
  const created = new Set<string>();
  const head = /\bcreate\s+(?:or\s+replace\s+)?function\s+("?[a-z_][a-z0-9_]*"?\s*\.\s*"?[a-z_][a-z0-9_]*"?)\s*\(/g;
  for (const text0 of sql) {
    // Lexical context: only a head outside every literal, dollar-quoted body, quoted identifier and comment is a
    // declaration (a CREATE written inside SQL data creates nothing).
    const text = pgFoldUnquoted(maskSqlLiterals(text0));
    for (const m of text.matchAll(head)) {
      const open = m.index! + m[0].length;
      let depth = 1;
      let i = open;
      for (; i < text.length && depth > 0; i++) {
        if (text[i] === "(") depth++;
        else if (text[i] === ")") depth--;
      }
      if (depth !== 0) continue;
      // Non-ASCII refusal, on the ORIGINAL text of the whole head (CREATE through the matched ')'), before anything
      // below relies on JS whitespace: PostgreSQL treats every non-ASCII character, U+00A0 NO-BREAK SPACE included, as
      // an identifier character, while JS \s and trim() treat several of them as whitespace and would drop one from
      // a name. No supported head contains one; credit nothing (under-credit).
      if (/[^\x00-\x7f]/u.test(text0.slice(m.index!, i))) continue;
      // Conservative refusal: the paren scan, the comma split and the comment strip do not track quoting, so a quoted
      // identifier or a literal anywhere in the argument list (which may itself have closed the scan early) makes the
      // whole header ambiguous. Credit nothing for it (under-credit, the safe direction), before any dequoting.
      if (/["'$]/u.test(text.slice(open, i - 1))) continue;
      const fn = normalizeGrantTarget(`${m[1]!.replace(/\s+/g, "")}(${text.slice(open, i - 1)})`);
      if (fn) created.add(fn);
    }
  }
  return created;
}

/**
 * The "<fn> <role>:EXECUTE" grants that the given (pending, not-yet-ledgered) migration SQL
 * installs with a literal `GRANT EXECUTE ON FUNCTION <sessions.fn(args)> TO <role>[, ...];`
 * (also inside DO blocks). Only plain EXECUTE without GRANT OPTION, only schema-qualified
 * sessions functions with an argument list; signatures are normalized to the manifest's
 * regprocedure spelling (argument names and modes dropped, type aliases such as timestamptz
 * resolved), roles match exactly. Dynamic SQL (EXECUTE format(...)) is not recognized, so
 * such a grant stays refused by the preview: under-crediting is the safe direction. A later
 * pending REVOKE is not modelled; the migrator's exact post-apply check stays authoritative.
 */
export function pendingExecuteGrants(pendingSql: readonly string[]): Set<string> {
  const grants = new Set<string>();
  // Matched on the lexically visible text (case-insensitive, offsets equal to the original), then the target and role
  // spans are read from the ORIGINAL text at the same offsets: masking blanks quoted identifiers, and the visible text
  // only decides WHERE a GRANT counts, not how its names are spelled.
  const statement = /\bgrant\s+execute\s+on\s+function\s+([^;]+?)\s+to\s+([^;]+?)\s*;/dgiu;
  for (const sql of pendingSql) {
    // Lexical context: a GRANT is credited only where the migration runs it, a top-level statement or a statement in a
    // top-level DO block of the straight-line form (the real tree issues 13 of its 232 grants that way). Everything
    // else is masked: a GRANT written inside a CREATE FUNCTION or PROCEDURE body (runs at call time, if ever) or any
    // other literal or comment grants nothing. A GRANT inside an EXECUTE string is not parsed (under-credit), as before.
    const visible = grantVisibleText(sql);
    for (const m of visible.matchAll(statement)) {
      const [s0, s1] = m.indices![0]!, [t0, t1] = m.indices![1]!, [r0, r1] = m.indices![2]!;
      // Non-ASCII refusal on the ORIGINAL statement, before any JS whitespace matching or trimming (see
      // createdSessionsFunctions): U+00A0 after a role or a name is part of that identifier in PostgreSQL, but JS \s
      // and trim() drop it. The match span includes any such character the delimiters consumed.
      if (/[^\x00-\x7f]/u.test(sql.slice(s0, s1))) continue;
      // Quoted identifiers are case-sensitive in PostgreSQL and unquoted ones fold to lower case. So a quoted name or
      // role is accepted only when it is ALREADY a lower-case plain identifier (it then names exactly what its folded
      // spelling names). This is checked on the original text BEFORE any folding. A quoted mixed-case name
      // ("Receiver", "Sessions") refuses the whole statement: under-credit, never another object's key.
      const rawTargets = sql.slice(t0, t1), rawRoles = sql.slice(r0, r1);
      if (/\bwith\s+grant\s+option\b/iu.test(rawRoles) || /\bgranted\s+by\b/iu.test(rawRoles)) continue;
      const roles = rawRoles.split(",").map((r) => {
        const t = r.trim();
        const q = /^"([a-z_][a-z0-9_]*)"$/u.exec(t);
        return q ? q[1]! : t.includes('"') ? "" : pgFoldUnquoted(t);
      });
      if (roles.some((r) => !/^[a-z_][a-z0-9_]*$/.test(r))) continue;
      // Conservative refusal: the target split and normalizeGrantTarget's paren match do not track quoting. A quoted
      // name segment is accepted only as a lower-case plain identifier ("sessions"."fn"); any other quote, in particular
      // any quote in an argument list (a quoted parameter name, a literal), credits nothing for the whole statement.
      const dequoted = rawTargets.replace(/"([a-z_][a-z0-9_$]*)"(?=\s*[.(])/gu, "$1");
      if (/["'$]/u.test(dequoted.replace(/\$(?=[a-z0-9_]*\s*[.(])/giu, "")) || /\([^)]*["'$]/u.test(dequoted)) continue;
      const unquotedNames = pgFoldUnquoted(dequoted);
      for (const target of splitTopLevel(unquotedNames)) {
        const fn = normalizeGrantTarget(target);
        if (fn) for (const role of roles) grants.add(`${fn} ${role}:EXECUTE`);
      }
    }
  }
  return grants;
}

/** Read-only preview of the exact-ACL drift check, split by what the migrator would do. */
export interface FunctionAclPreview {
  /** The runtime role whose RUNTIME_APPLICATION_FUNCTIONS grants are expected (null: none). */
  runtime_role: string | null;
  /** Grants present but not expected ("fn: entry"; "<default>" is the built-in PUBLIC EXECUTE): the migrator refuses these. */
  function_acl_drift_extra: string[];
  /**
   * Grants expected but absent that the migrator adds: the runtime role's
   * RUNTIME_APPLICATION_FUNCTIONS grants (installRuntimeApplicationAcl),
   * "fn: <function>" for a manifest function a pending migration still has to create, and
   * a manifest EXECUTE grant on an existing function that a pending migration's SQL grants
   * (pendingExecuteGrants).
   */
  function_acl_missing: string[];
  /**
   * Grants expected but absent that nothing re-adds: a non-runtime manifest grant on an
   * existing function, or a manifest function missing with no migration pending. The
   * migrator refuses these (function_acl_drift).
   */
  function_acl_missing_refused: string[];
  /**
   * PUBLIC EXECUTE the migrator would revoke before its check (its REVOKE ... FROM PUBLIC
   * on every sessions function), so not refused; reported because such a function is
   * PUBLIC-executable now.
   */
  function_acl_public_revoked: string[];
}

/**
 * The same comparison as sessionsFunctionAclDrift (manifest plus the runtime application
 * ACL the migrator installs), read-only and split into extras and missing grants. Missing
 * runtime grants are expected before the first migrate; only extras would be refused.
 * pendingMigrations is either a flag or the SQL of the pending steps (preferred): with the
 * SQL, a missing manifest EXECUTE grant that a pending step adds is pending-added, not
 * refused. The migrator's own exact check after apply (sessionsFunctionAclDrift) is unchanged.
 */
export async function sessionsFunctionAclPreview(
  client: GuardClient,
  runtimeRole: string | undefined,
  pendingMigrations: boolean | readonly string[] = false,
): Promise<FunctionAclPreview> {
  // An array is the SQL of the pending (not-yet-ledgered) steps: pending iff non-empty, and
  // its literal EXECUTE grants are credited. `true` only tolerates absent functions.
  const pending = Array.isArray(pendingMigrations) ? pendingMigrations.length > 0 : pendingMigrations === true;
  const pendingGrants = Array.isArray(pendingMigrations) ? pendingExecuteGrants(pendingMigrations) : new Set<string>();
  const manifest = await sessionsFunctionAclManifest();
  const runtimeFunctions = runtimeApplicationAclCatalog().functions;
  const actual = await sessionsFunctionAcl(client);
  const extra: string[] = [];
  const missing: string[] = [];
  const missingRefused: string[] = [];
  const publicRevoked: string[] = [];
  // Multiset counts, as the migrator's drift check compares sorted arrays: the same
  // grantee:privilege from two grantors counts twice and is a surplus.
  const counts = (xs: string[]) => {
    const m = new Map<string, number>();
    for (const x of xs) m.set(x, (m.get(x) ?? 0) + 1);
    return m;
  };
  for (const fn of [...new Set([...Object.keys(manifest), ...Object.keys(actual)])].sort()) {
    const runtimeEntry =
      runtimeRole && runtimeFunctions.includes(fn)
        ? `${runtimeRole}:EXECUTE`
        : null;
    const expectedList = [...(manifest[fn] ?? []), ...(runtimeEntry ? [runtimeEntry] : [])];
    const raw = actual[fn];
    if (raw === undefined) {
      if (manifest[fn])
        (pending ? missing : missingRefused).push(`${fn}: <function>`);
      continue;
    }
    // Model the migrator's REVOKE EXECUTE ... FROM PUBLIC: the built-in default becomes
    // owner-only, and PUBLIC EXECUTE entries go away.
    const have: string[] = [];
    for (const e of raw)
      if (e === "<default>") {
        publicRevoked.push(`${fn}: <default>`);
        have.push("<owner>:EXECUTE");
      } else if (e.startsWith("PUBLIC:EXECUTE")) publicRevoked.push(`${fn}: ${e}`);
      else have.push(e);
    const want = counts(expectedList);
    const got = counts(have);
    for (const [e, n] of [...got].sort())
      for (let i = want.get(e) ?? 0; i < n; i++) extra.push(`${fn}: ${e}`);
    for (const [e, n] of [...want].sort())
      for (let i = got.get(e) ?? 0; i < n; i++)
        // Only the runtime grants are (re)installed by the migrator, plus an EXECUTE grant a
        // pending migration's SQL adds (pending-added, like a missing function); any other
        // missing manifest grant on an existing function is refused.
        (e === runtimeEntry || pendingGrants.has(`${fn} ${e}`) ? missing : missingRefused).push(
          `${fn}: ${e}`,
        );
  }
  return {
    runtime_role: runtimeRole ?? null,
    function_acl_drift_extra: extra,
    function_acl_missing: missing,
    function_acl_missing_refused: missingRefused,
    function_acl_public_revoked: publicRevoked,
  };
}

/**
 * Every sessions function's ACL after a migrate, normalized for comparison with the
 * committed manifest (src/hoopdb/sessions-function-acl.json): grantee names (PUBLIC for
 * the pseudo-role; <owner> for the function owner), privilege, "*" for GRANT OPTION.
 * A NULL ACL (built-in default: owner plus PUBLIC EXECUTE) is reported as ["<default>"].
 */
export async function sessionsFunctionAcl(
  client: GuardClient,
): Promise<Record<string, string[]>> {
  const rows = (
    await client.query<{ fn: string; entries: string[] | null }>(
      `SELECT p.oid::regprocedure::text AS fn,
              CASE WHEN p.proacl IS NULL THEN NULL ELSE (
                SELECT array_agg(
                         CASE WHEN a.grantee = 0 THEN 'PUBLIC' WHEN a.grantee = p.proowner THEN '<owner>' ELSE (SELECT rolname FROM pg_roles WHERE oid = a.grantee) END
                         || ':' || a.privilege_type || CASE WHEN a.is_grantable THEN '*' ELSE '' END ORDER BY 1)
                  FROM aclexplode(p.proacl) a) END AS entries
         FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = 'sessions' ORDER BY 1`,
    )
  ).rows;
  return Object.fromEntries(
    rows.map((r) => [r.fn, r.entries ?? ["<default>"]]),
  );
}
