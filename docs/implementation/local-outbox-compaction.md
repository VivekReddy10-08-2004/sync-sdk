# Local SQLite outbox compaction

> **Proposed implementation.** This document changes no runtime behavior. The
> current [retention contract](../retention.md) still applies.

## Goal and scope

Make long-running device storage grow more slowly by removing full mutation
bodies once the device has durably recorded an eligible terminal result. Keep
the minimum evidence needed by existing callers for replay identity, dependency
resolution, result reporting, and restore recovery. Keep the server-derived
local replica available for offline reads.

The first change is an explicit, bounded SQLite maintenance operation. The
host chooses when to run it. Consider automatic scheduling only after the
storage and latency qualification below. Server change-feed and result
retention, physical file shrinking, local replica configuration, and selective
replication are outside this implementation.

## Audit of current consumers

| Current path | What it relies on | Compaction requirement |
| --- | --- | --- |
| `SQLiteStore.enqueue()` serializes the mutation with `model_dump_json()` and compares the stored body on duplicate IDs. It also compares scope, priority, delay, and explicit edges. | Exact local content and options, including the original timestamp and JSON representation. Accepted duplicates are checked before admission. | Keep the ID, a versioned equivalence check for the original body, and the same scheduling and explicit dependency data. A same-ID duplicate with different content or options must still fail. [Enqueue and admission](../../src/sync_sdk/store.py#L742) |
| `_load_pending()`, `pending()`, and `_prepare_dispatch()` parse unresolved bodies. Prerequisite checks join back to the outbox by mutation ID. | Full bodies for pending or quarantined rows. Applied status satisfies a prerequisite unless recovery has marked its effect as unverified. | Preserve every unresolved body. Keep compacted rows in the outbox with their existing IDs and statuses. Preserve dependency edges and the recovery exclusion. [Eligibility and claim](../../src/sync_sdk/store.py#L860) |
| `_pending_for_record()`, `_forward_dependencies()`, and `_reverse_delete_dependencies()` inspect unresolved writes and local records. | Full unresolved bodies and the local replica for foreign-key inference. | Do not change inference, the replica, or the set of unresolved rows. [Dependency inference](../../src/sync_sdk/store.py#L617) |
| `SyncClient.sync_once()` validates the acknowledgement ID set before calling `store.acknowledge()`. `results()` and `_failure_roots()` read saved results. | A committed, matching local result, the original result message, and result ordering. | Treat a committed result as the compaction prerequisite. Keep the full `MutationResult` and outbox position. HTTP request completion and receipt of a pull page do not settle the outbox. [Client acknowledgement](../../src/sync_sdk/client.py#L623) · [Saved results](../../src/sync_sdk/store.py#L1239) · [Dependency diagnostics](../../src/sync_sdk/store.py#L995) |
| `uncertain_mutations()` and `reconcile_mutation()` reconstruct and compare the original write. The client uses its wire fingerprint for authoritative history lookup. | Original pending or held contents, identity, and the recovered replica. | Preserve these bodies until reconciliation has committed a terminal result. Do not change the wire fingerprint or history protocol. [Store reconciliation](../../src/sync_sdk/store.py#L1289) · [Client history lookups](../../src/sync_sdk/client.py#L168) |
| `promote_snapshot()` validates unsent work and inspects the latest applied mutation per record in outbox position order. | Full unsent bodies, and the entity, record ID, operation, mutation ID and saved result of prior applied writes. It compares record existence or version against the recovered replica. | Support both full and compacted applied rows in the latest-effect check. Preserve the existing delete, missing-record, and version rules and exposure of possible data loss. [Snapshot promotion](../../src/sync_sdk/store.py#L1530) · [Latest applied effects](../../src/sync_sdk/store.py#L1594) |
| `_migrate()` parses old bodies to backfill missing entity metadata. | Valid legacy full bodies during schema migration. | Complete the legacy backfill before a row is eligible. Preserve all legacy results and cursors. [Schema migration](../../src/sync_sdk/store.py#L312) |

The wire [mutation fingerprint](../../src/sync_sdk/models.py#L82) deliberately
omits fields such as `created_at`. It cannot replace the existing local
duplicate check without changing which requests the device accepts.

## Proposed representation

Keep the existing outbox row as the acknowledgement ledger. Reuse its mutation
ID, entity, record ID, position, status, result and scheduling columns, plus the
explicit and inferred dependency rows. The result already stores the server
version. Two nullable SQLite columns, set only for compacted rows, suffice:

| Column | Value and purpose |
| --- | --- |
| `compacted_body_sha256` | 32-byte SHA-256 of the exact UTF-8 bytes previously kept in `body`. Compare it with the digest of the new `model_dump_json()` on a local same-ID enqueue. Define this digest format with the new schema; any future change needs a versioned decoder or migration. |
| `compacted_operation` | Original `create`, `update`, or `delete`, retained for the recovery effect check. |

The existing `body TEXT NOT NULL` can remain. Replace it with the empty string
only when both compaction columns are set in the same statement. Valid serialized
mutation JSON is always nonempty. Identify a compacted row by its summary
columns and reject partial or inconsistent summaries on code paths that consume
them. When an unresolved reader encounters an empty or compacted body, fail the
operation as an integrity error. Never construct a synthetic mutation from the
summary or transmit it.

An additive schema increment from the current outbox schema 5 avoids a table
rebuild. The migration itself adds the columns and finishes existing backfill;
it does not compact old rows. Use a pre-upgrade backup for rollback to an older
SDK. Schema-aware older builds should reject the newer schema. Require
operational exclusion of legacy builds that do not enforce the schema marker
before compacting shared device files. [Current schema and guard](../../src/sync_sdk/store.py#L48)

## Compaction operation

Proposed SQLite-specific API: `compact_acknowledged(max_rows=100, after_position=0)`.
Return rows examined, rows compacted, and the last examined position when the
scan should continue. The position is a maintenance cursor only. It has no
relationship to the device's server replay cursor.

1. Validate the arguments and start one SQLite write transaction. Materialize
   a bounded list of candidate IDs and positions after `after_position`,
   ordered by position. Select terminal
   rows with a result and no summary. Then fetch one full body at a time by
   ID. Finish the candidate query before updating the outbox. The row budget
   bounds body reads and updates per call. SQL can still visit other rows to
   find candidates, and an individual body can be large.
2. Select only rows with status `applied`, `conflict` or `rejected`. Require a
   parseable result matching both the row's ID and status,
   and an intact, uncompacted body. For `applied` require a saved server
   version in the initial implementation. Preserve full bodies for applied
   IDs currently flagged as potential data loss. Preserve pending,
   quarantined, cancelled, inconsistent and unverifiable candidates.
3. Derive the local digest and operation from the original body, then
   atomically store the summary and clear the body by row ID. Keep selection,
   validation, and update in the same write transaction. A failed transaction
   leaves the old bodies available.
   Repeating a committed sweep cannot remove additional evidence.
4. Continue from the last row examined even if every row in a chunk was
   skipped. Start a new sweep from zero when needed to catch older mutations
   acknowledged after a previous sweep passed their positions. If the
   transaction rolls back, its cursor must not advance. The host can restart
   a sweep after a process exit.

Run through the SQLite connection's existing serialized execution mechanism
when integrating it into an async host. Avoid an automatic scan on enqueue,
dispatch, acknowledgement, migration, or startup. Keep existing process
ownership, `WAL`, and `synchronous=FULL`. Add an index only if the storage
benchmark and `EXPLAIN QUERY PLAN` show that bounded sweeps need one.
[Serialized SQLite worker](../../src/sync_sdk/store.py#L266) ·
[Dispatch transaction](../../src/sync_sdk/store.py#L932)

### Recovery parity check

Update the applied-effect scan in `promote_snapshot()` to read coordinates
already stored by the outbox, confirm that legacy and summary rows use the
same record keys, and take operation from the compacted summary or the
uncompacted body. Continue selecting the latest applied mutation per record by
outbox position. Do not drop flags from `recovery_potential_data_loss` or treat
a matching ID alone as proof that an effect survived. Unsent revalidation and
transmitted-but-unacknowledged reconciliation keep using their existing full
payloads.

A later restore can expose the loss of a previously compacted applied write.
The summary preserves the ability to identify and block on that loss. The
SDK cannot reconstruct the removed original payload from SQLite. Automatic
replay of acknowledged work after a restore is outside this feature.
[Hybrid recovery behavior](../hybrid-recovery.md#outbox-behavior-during-recovery)

## Tests and acceptance criteria

| Case | Assertion | Existing test or starting point |
| --- | --- | --- |
| Legacy upgrade and restart | Open a v5 file with mixed statuses and an older supported fixture. Migration retains full bodies, results, dependency rows and cursor. Compact, reopen, and verify mixed full and compacted rows. Fault during migration leaves the old schema usable. | [Queue migration tests](../../tests/integration/test_queue_scheduling.py#L42) |
| Eligible vs. protected states | Remove bodies only for eligible acknowledgements. Pending, deferred, claimed without a result, quarantined, cancelled, already flagged loss and applied without a server version retain exact bodies. An invalid result or inconsistent summary cannot authorize removal. | [Dispatch claim tests](../../tests/integration/test_dispatch_claims.py) · [HTTP 413 tests](../../tests/integration/test_byte_batching.py) |
| Duplicate enqueue | Same ID, exact body and options stays a no-op even at the admission limit. Changed timestamp, payload representation, priority, scope, delay, or explicit edge still fails. A matching duplicate never restores the old body or sends again. | [Identity and mutation ID tests](../../tests/integration/test_reliability.py#L784) · [Replay at the admission limit](../../tests/integration/test_queue_scheduling.py#L462) |
| Dependency and diagnostics parity | A future dependent can reference a compacted successful prerequisite. Compacted conflict/rejection keeps the original reason and blocks existing dependents. New prerequisites on those failed IDs are still refused. `results()`, `blocked()`, and `diagnostics()` give the same results and ordering. Test explicit and inferred edges. | [Dependency tests](../../tests/integration/test_queue_scheduling.py#L411) · [Conflict blocks dependents](../../tests/integration/test_queue_scheduling.py#L553) |
| Restore after compaction | Compare compacted and full-body runs from the same fixture. Check latest applied create/update/delete; older superseded effects; missing records; version below or at the saved version; possible-loss reporting; and dependent blocking after promotion. | [Snapshot promotion and loss detection](../../tests/integration/test_snapshot_recovery.py#L111) · [Live PostgreSQL snapshots and physical restore](../../tests/integration/test_postgresql_snapshots.py) |
| Unknown outcomes | Lost replies, dispatched singleton 413, and unverified history cannot lead to compaction. A successful authoritative reconciliation can make the row eligible after the result commits. If the stored effect is absent, retain the hold and full body. | [Reconciliation tests](../../tests/integration/test_mutation_reconciliation.py#L99) · [Ambiguous 413](../../tests/integration/test_byte_batching.py#L129) |
| Interrupted or concurrent maintenance | Kill the process between summary write and commit, then reopen. The batch is entirely uncompacted or entirely valid after commit. Exercise a competing enqueue, acknowledgement, or recovery on the worker and foreground connections. Retry a sweep with skipped rows and rows acknowledged behind its cursor. | [Process crash and acknowledgement tests](../../tests/integration/test_reliability.py#L387) · [Serialized producer test](../../tests/integration/test_reliability.py#L715) |
| Save and dispatch correctness | Same remote effects, durable results, cursor, and retry behavior as without compaction. No change in replica visibility or ordinary sync connection semantics. Existing equal-ID and tenant isolation tests still pass. | [Reliability suite](../../tests/integration/test_reliability.py) · [Partitioned sync suite](../../tests/integration/test_partitioned_sync.py) |

Use temporary databases and deterministic barriers for crash/race tests. Run
the local core and optional diagnostics suites, then the hosted live database
and image checks on the exact candidate commit. Include the real PostgreSQL
backup/restore case with acknowledged bodies compacted before the restore.
Report expected skips and separate local evidence from shared CI runners.
[Test environments](../../TESTING.md) · [Hosted adapter workflow](../../.github/workflows/database-adapters.yml)

## Device storage benchmark

Add an isolated benchmark with paired runs on fresh file-backed SQLite stores:
full-history baseline and compaction with a bounded sweep after each completed
sync interval. Use a deterministic seed, repeated edits to a small fixed set
of records, realistic JSON body sizes, and a large-payload case. A fixed
replica cardinality isolates outbox growth from the number of synced records.
Include a restart between intervals and a final correctness audit. Reuse the
benchmark environment recorder and the existing enqueue and dispatch workloads
for comparison with and without maintenance. [Environment recorder](../../benchmarks/environment.py)
· [Enqueue scaling](../../benchmarks/enqueue_scaling.py) ·
[Dispatch latency](../../benchmarks/worker_dispatch.py)

- Record sampled live payload bytes and counts for pending, held, and
  compacted rows, results and dependency rows, main-file and WAL sizes,
  `page_count`, `page_size`, and `freelist_count`. Report
  `(page_count - freelist_count) * page_size` separately from actual
  filesystem size. Extend monitoring only if the benchmark shows that
  existing `storage_growth()` counters are insufficient.
- Report enqueue and durable commit-to-dispatch p50/p95/p99, throughput,
  and compaction duration with identical workloads and durability. Measure
  lock waits separately in a contention workload if needed.
  Record peak disk and memory, replication correctness, and queue drainage.
  Confirm logical payload elimination and a smaller live-page growth slope
  for the repeated-edit workload. Compare free-page reuse over subsequent
  cycles. Agree on an acceptable latency overhead before promoting a default.
- If showing physical file shrinkage, report it as a separate offline
  maintenance experiment under the same snapshot of the data. SQLite can
  reuse freed database pages even when the filesystem size remains unchanged.
  Compaction does not promise secure deletion from WAL files, unused pages,
  or backups. [SQLite VACUUM](https://www.sqlite.org/lang_vacuum.html) ·
  [SQLite WAL](https://sqlite.org/wal.html)

Export raw machine-readable samples, versions and hardware, workload
parameters, and test outcomes. Compare each pair within the same environment.
Do not claim bounded total history: IDs, acknowledgements, edges, and the
optional replica still occupy space after payload compaction.

## Follow-up decision for sync-only storage

Evaluate separately whether a device can avoid materializing a replica while
maintaining dependency inference, cursor correctness, and authoritative
reconciliation. Today both inference and recovery use local records. Document
what happens to `get_record()`, external references, snapshot promotion,
and verified effects before proposing any configuration switch. The
compaction milestone keeps all current replica semantics.
[Local client configuration](../../src/sync_sdk/configuration/models.py#L23) ·
[Client builder](../../src/sync_sdk/configuration/builders.py#L180) ·
[Atomic page application](../../src/sync_sdk/store.py#L1652)
