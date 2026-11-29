# 062560: scoped revocation (design checkpoint; no placement, no migration)

This design addresses lander ruling 648b1ec42fb6. The proof at 76fe99b2 shows a regression: erasing session `a` also revokes
the adopted session `b` in the same org. That happens because 062340's history is scoped only to the org (option i). This
design scopes **revocation** so that `b` stays readable, while every ambiguous or unexplained erase still revokes the whole
org, as it does today.

## What stays unchanged

- 062340's bytes, its recorders, its history shape, its release accounting and its replay barrier inputs.
- The direct replay barrier (`refused_stale_claim`) stays per history row and org-wide. It is conservative.
- The write-side refusals stay org-wide (`refused_erased` at publish, commit, prepare and activate). An unrelated erase
  delays a write, and the write is retried with a new bound. It never admits an unverified write.

## What is added (062560 objects only)

1. `sessions.cutover_erasure_scopes`. It holds one row per recorder **event per org**, the same multiplicity as 062340's
   history rows. Its columns:
   - `erased_org, source, op, xid` (default `pg_current_xact_id()`);
   - `scope_kind` (`session`, `user` or `org`);
   - `workspace_id, user_id, origin_id, source_kind, session_id, session_id2`, which are NULL where the source has no such
     column.

   The table is insert-only, and is protected by the same guard pattern as 062340.
2. A companion `AFTER ROW` trigger on each of the 15 sources. It writes the scope of every INSERT, UPDATE and DELETE, in
   the writer's own transaction, so the scope commits exactly when the history row commits. An UPDATE whose OLD and NEW
   scopes differ is recorded as `org`.
3. **Revocation (the verdict and adopt only).** Effect `e` is revoked if a history row `h` of the org is not visible in
   `e.published_snapshot` and `h` is not *explained as non-covering*. That holds only when both of these are true:
   - **Complete accounting.** For `h`'s group `(org, xid, source, op)`, the number of scope rows equals the number of
     history rows. Both are written in the same transaction under the same xid, so they become visible together.
   - **No scope row in the group covers `e`:**
     - `org` covers every effect.
     - `user` covers `(workspace_id, user_id)`.
     - `session` covers `(workspace_id, source_kind, session_id)`. It is narrowed by `user_id` and `origin_id` where
       the source has them, and `session_id2` also matches.
     - A scope with no source (`session_analysis_purge_fences`) covers that session id under every source.

   Every ambiguity fails closed and revokes the org:
   - A row written before 062560 has no scope row, so its group fails the accounting.
   - A disabled companion trigger also fails the accounting.
   - So does an owner insert straight into the history.
   - A NULL scope column counts as `org`.
   - So does any source whose identity mapping (below) is not confirmed.

## Scope per source (from the schema; the identity mapping needs the history owner's confirmation)

| source | scope | key columns |
|---|---|---|
| upload_deletions, upload_erasure_rearm, ingest_frozen_source_deletions | session | ws, user, origin, source, session |
| session_erasure_fences, session_erasure_receipts, session_erasure_events, session_erasure_runs, session_erasure_writes, relayfacts_erasure_fences | session | ws, source, session |
| session_erasure_scopes | session | ws, source, session_id and target_session_id (session_id2) |
| session_analysis_purge_fences | session (any source) | ws, session |
| operator_user_erasures, upload_resets, ingest_frozen_source_resets, session_analysis_purge_authority | user | ws, user |

An effect identifies its session as `(workspace_id, user_id, origin_id, source, session_id)`, using the ingest's own
session id. For each source, the `session_id` must be that same id. Any source where that is not confirmed is recorded
as `org`.

## Proof plan (PGlite with the real 062340; then the C3 route)

- The C3 regression at 76fe99b2 flips. `a` is erased during an awaited read and gives 404 terminally on the first page and
  the next one. Adopted `b` is **served**, and the other-org control `c` is served.
- A user-scope erase (`upload_resets` for `b`'s user) revokes `b`.
- `session_erasure_scopes` with `target_session_id = b` revokes `b`.
- An analysis purge of `b`'s session id under no source revokes `b`.
- A pre-062560 history row, a disabled companion trigger (a mismatched count), a direct owner history insert, and an
  UPDATE that changes scope each revoke the whole org.
- A shared xid carrying two erasures (`a` and `b`) revokes both. One xid carrying an erasure of `a` plus a scope-less
  row revokes the org.
- Mutation: removing the count check must make the disabled-trigger case fail.

## Questions for the 062340 owner (sessions-authority-evidence) before implementing

1. Do 062340's guards accept extra `AFTER ROW` triggers on the 15 sources? This covers `recording()` (the xmin check on
   its own trigger rows), the source-list test, and any shape check over the sources' triggers. If they don't, is a
   different capture point acceptable?
2. For each source, is `session_id` the ingest session id (the same identity space as `upload_deletions.session_id`)?
   Which sources should be recorded as `org` instead?
