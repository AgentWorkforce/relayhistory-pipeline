# Ingest bookkeeping space reclaim

## Run order

Request explicit approval per production step.

1. Verify the growth census and estimate how much each phase can actually
   delete. Record heap, index and TOAST bytes separately, along with current
   disk free space, WAL and replication lag. In the December 6 sample, 1,391
   of 1,395 committed staged batches still had a non-redacted intent. Split
   this group into active outbox references, retired intents awaiting a
   barrier, and other non-redacted stages. Use separate publication and GC
   approvals to address any backlog through their existing lifecycle. A
   cleanup canary will retain decisions for those claims.
2. Apply 20261206200000 in the normal migration path.
3. Verify and, where needed, build each supporting index under the [index packet](ingest-bookkeeping-cleanup-indexes.md).
4. Run count-only ticks on the target phase and sample the entire key range.
   Include pending, live, retired and redacted stages in the census. An
   evidence or stage blocker is grounds for keeping its decisions. Custody
   keeps the lowest key per user, workspace and org to preserve user erase's
   `RH040` evidence check even after all of that user's live witnesses detach.
5. Approve the SQL settings and scheduled deletion for one phase at a time.
   Start with decisions, then seats, then detached live-witness custody.
6. Census the separate claim-attempt archive phase before estimating
   recoverable claim-attempt bytes.
7. Pause the schedule before a physical rewrite. Approve and validate one
   relation at a time, then measure reclaimed space and re-evaluate the next
   relation.

## Scheduled tick

Use a separate owner-only scheduler process, with one active invocation per
phase and a persistent checkpoint for each phase and mode. The job command is
`bun run scripts/ops/ingest-bookkeeping-cleanup.ts --phase decisions --limit 2000 --max-pages 3`.
The scheduler streams one line of JSON containing `ownerUrl` directly from
its secret provider to standard input. Provision a filesystem path for
`INGEST_BOOKKEEPING_CLEANUP_CHECKPOINT` in a job-owned directory. This file
contains only the phase, mode and a resume cursor. Configure a single
non-overlapping timer per checkpoint. For example, a systemd oneshot service
can run the command and an `OnUnitInactiveSec=30s` timer can schedule it.
Set the timer or supervisor's hard process deadline independently of the
in-process 10-second deadline.

The job is disabled unless `INGEST_BOOKKEEPING_CLEANUP_ENABLED` is exactly
`true`. Enabled invocations count in read-only database transactions unless
`--execute` is passed. For a delete, the SQL setting must also be enabled,
with dry run off and the selected phase enabled. The SQL configuration
function accepts `enabled`, `dryRun`, `decisions`, `seats`, `custody` and
`minAgeDays`. Caps are 5,000 scanned rows and 10 seconds per tick, 5 seconds
per SQL page, and 100 ms for a lock. The configured page count or page size
can lower the throughput. At a 30-second period, 5,000 rows per tick is a
ceiling of 14.4 million scanned rows per day before runtime and contention
losses. Measure committed deletion rate against incoming rows before
predicting backlog drain.

Each tick emits scanned, eligible, deleted and skipped counts, reference and
lifecycle blockers, retry reason, and the oldest eligible row's seconds
beyond the age cutoff in the pages visited. Phase A lifecycle and Babysitter
blockers count claims. Phase B blockers count rows. Several reasons can
apply to one claim or row. A skipped page is revisited from its prior cursor.
A completed sweep saves a null cursor so later sweeps revisit rows that have
since aged or detached. A process can stop between a commit and its
checkpoint update. The next tick can safely revisit that page.

Pause on an ACK p99 regression, page timeouts without forward progress, disk
or WAL pressure, or replication lag beyond the site's thresholds. To stop
deletion, stop the timer and disable the SQL switch. An in-flight page can
finish within its bounds. Markers and deleted rows are permanent at commit.
The migration's down is available before the first committed delete by the
new code and refuses afterward.

## Separate phase for claim-attempt record archives

The December 6 sample found 33.5 million estimated live TOAST chunks, about
88,000 dead chunks, and zero retired records across 6,151 sampled attempts.
The records field accounted for about 97% of the sampled stored bytes across
the four measured metadata columns. The observed TOAST allocation measures
stored metadata. It cannot serve as an estimate of immediately reclaimable
space.

Use the 038000 eligibility predicate for a count-only sample and estimate
stored bytes of the eligible records. A batch must be committed, all intent
rows for its claim must be redacted, and no stage for the claim may have a
publication attempt. Publication replay still reads the original records.
Normal publication and GC can make a claim terminal for decision cleanup while
its publication attempt continues to keep its records in SQL.

Before approving archive writes, prove that the E3 eraser can discover the
archive prefix and delete all associated object versions, including objects
left by a PUT whose SQL retirement subsequently failed. The current per-user
erase walks machine prefixes, while 038000 uses an org/workspace/date prefix
without a machine component. This packet leaves archive writes pending that
proof or a reviewed eraser change.

After that proof and separate approval, the existing [archive operator](../../scripts/ops/claim-records-archive.ts)
supports dry run by default. Start with `--limit 10 --max-pages 1`, the approved
bucket, region and KMS key, and the owner connection streamed over stdin.
Record the count and bytes. An approved execute canary writes each object
create-only, reads it back to verify its hash, and asks SQL to recheck
terminality under the claim's locks before clearing records. Follow the resume
cursor in small pages. Confirm replay and erase on an approved test fixture.
Measure the eligible and archived bytes before asking for a physical rewrite
of the claim-attempt heap, TOAST and indexes.

## Physical rewrite

A delete frees space for reuse after vacuum. It does not normally reduce the
relation's files. Plan a full physical rewrite only after retention yields
enough free space to justify it. Confirm provisioned storage and billing with
the provider separately from PostgreSQL's relation sizes. [PostgreSQL VACUUM](https://www.postgresql.org/docs/17/sql-vacuum.html) · [Supabase disk and database size](https://supabase.com/docs/guides/platform/database-size)

Supabase documents `pg_repack` support on managed Postgres. Confirm this
instance's installed and available versions from `pg_available_extensions`,
provider permission to enable it, matching client version, supported direct
connection, approved table-owner role, and a valid primary key on the target.
Supabase's non-superuser repack requires extension version 1.5.2 or later and
`--no-superuser-check` on CLI invocations.
Rehearse on a representative restored copy with concurrent ACKs. Use one
relation and one worker, a short lock-wait timeout, and `--no-kill-backend`.
Start with `--dry-run` once the tool and extension have been approved.
`pg_repack` takes short `ACCESS EXCLUSIVE` locks at setup and swap. Version
1.5.3 holds a `SHARE UPDATE EXCLUSIVE` lock during the copy and adds
change-capture writes. A hot table can outpace
catch-up. Reserve roughly twice the target relation's total bytes as free
space, plus local margin for change capture, WAL, replication retention,
and concurrent growth. [Supabase pg_repack](https://supabase.com/docs/guides/database/extensions/pg_repack) · [pg_repack manual](https://reorg.github.io/pg_repack/)

If the extension, role, write load or headroom rules out repack, plan a scoped
`VACUUM (FULL, ANALYZE)` in a coordinated maintenance window. It holds
`ACCESS EXCLUSIVE` through the rewrite and index rebuild. Reserve space for
the new heap, TOAST and indexes plus WAL before starting. Drain every reader
and writer that needs the table, including immediately dependent tables and
FK checks. An online table swap would need its own design for FK OIDs, RLS,
grants, triggers, sequences, CDC and write replay. [PostgreSQL VACUUM](https://www.postgresql.org/docs/17/sql-vacuum.html)

| Relation | When a rewrite is justified | Example active rewrite time |
|---|---|---|
| `ingest_lazy_ack_decisions` | After Phase A and analysis of the surviving stage and Babysitter references | 1.3–3.9 hours at 229 GiB |
| `ingest_receipt_seats` | After Phase A then Phase B; surviving current and referenced seats stay authoritative | 1.4–4.2 hours at 246 GiB |
| `ingest_custody_records` | After Phase B; imported, still-referenced and per-user erase witness custody stays | 6–18 minutes at 17 GiB |
| `ingest_claim_attempts` | After separate approval for 038000 retirement, and after confirming reclaimable TOAST and GIN bloat | 0.6–1.8 hours at 105 GiB |
| `ingest_lazy_native_slots` | Only if measurements demonstrate bloat. Every live slot survives | 0.7–2.1 hours at 122 GiB |

The example ranges assume three times the listed size in total I/O at a
sustained 50–150 MiB/s. These are sizing examples. Replace the input with
measured scan, rebuild and WAL bytes and rehearsal rates. Add time for
snapshot waits, log catch-up, and the final lock. The full exclusive lock
for `VACUUM FULL` needs to fit the resulting outage window. ACK needs the
decision and seat tables, and claim initialization needs custody and native
slots.

After each rewrite, verify heap, index and TOAST sizes, constraint and index
validity, ownership, RLS, triggers, replica health, and synthetic claim, ACK,
publication, GC and erase checks. Compare sustained write latency to the
preflight baseline before resuming any cleanup timer.
