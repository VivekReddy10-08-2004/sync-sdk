# Retention and replay contract

Sync-SDK does not automatically prune synchronization history yet. This is
intentional: deleting history before snapshot recovery and replay-floor
coordination are verified for a scope could make an offline client silently
skip changes or make an old mutation ID execute twice.

> **Operational warning:** synchronization metadata grows without a fixed
> bound. Plan database capacity and alerts before production use. Do not
> manually delete or truncate SDK metadata to reclaim space: doing so can create
> cursor gaps, duplicate mutations, broken dependencies, or unrecoverable relay
> checkpoints. Retention becomes a release requirement before claiming bounded
> storage or supporting workloads where this growth is impractical.

## Independent retention domains

| Data | Required safety boundary |
| --- | --- |
| Server change feed | Keep every entry at or after the minimum supported replay position. A client below that position must receive a typed recovery-required response and obtain a consistent snapshot; it must never receive a partial incremental page. |
| Processed mutation results | Keep an ID and its fingerprint for at least as long as that ID remains acceptable as a retry. Deletion requires another durable mechanism that prevents the mutation from executing again. |
| Local acknowledged outbox | Keep rows referenced by unresolved dependencies, uncertain-outcome reconciliation, or restore recovery. Local cleanup must not erase evidence required to explain or recover pending work. |

The minimum supported replay position is scoped to one database generation
(epoch). It must account for the oldest supported offline client, durable Kafka
relay checkpoints, the oldest consistent snapshot, and the advertised replay
horizon. A restored database starts a different generation; retention cannot
substitute for epoch validation.

## Future pruning protocol

Before any server history is removed:

1. Produce and durably publish a snapshot representing one authoritative
   committed position and epoch.
2. Establish the minimum supported replay position no newer than that snapshot.
3. Verify every durable relay checkpoint is at or beyond the proposed boundary,
   or move that consumer through its documented recovery workflow.
4. Preserve processed mutation identities whose retries are still accepted.
5. Prune only in bounded transactions and expose the resulting boundary.

A request below the boundary must return a typed history-expired recovery error.
The client then follows the hybrid-recovery contract: stage a consistent
snapshot, classify pending mutations, reconcile uncertain transmissions, and
promote the recovered replica atomically. `SyncGateway` enforces a floor
reported by an adapter on pull and when reported by its write transaction.
The shipped stores provide no operator API for advancing a floor or pruning.

## Current diagnostics

`SQLiteStore.storage_growth()` reports local database bytes, total and
acknowledged outbox mutations, and dependency rows. SQLAlchemy and MongoDB
gateway stores expose async `storage_growth()` counters for change-feed entries,
processed mutations, and relay checkpoints. These methods expose counts only;
they never include mutation payloads and never delete records.

Operators should alert on sustained growth and capacity, but must not use these
counters as authorization to delete history. PostgreSQL snapshot recovery
and protocol enforcement are available. Safe compaction still requires
fencing incompatible readers and coordinating every durable relay checkpoint.

## Monitoring and capacity runbook

Poll the payload-free counters on a regular interval:

```python
local_growth = local_store.storage_growth()
server_growth = await gateway.store.storage_growth()
```

Track the counter deltas together with database-native table/index bytes and
free disk space. Alert on both a fixed headroom threshold and projected time to
exhaustion:

```text
days_to_full = (free_bytes - reserved_headroom_bytes) / daily_growth_bytes
```

Choose thresholds from the deployment's backup, restore and capacity-expansion
lead time; the SDK cannot supply one safe universal value. Keep tenant IDs,
record IDs and mutation payloads out of metric labels. PostgreSQL snapshot
session and retention-pin counts are diagnostic coordination state, not
permission to remove feed or mutation-result rows.

When capacity is low, expand storage or reduce incoming workload. A database
backup is necessary operational protection but is not a safe compaction
procedure. Until the future pruning protocol is implemented, do not manually
delete change-feed rows, processed-mutation results, relay checkpoints,
snapshot sessions/records/pins, epochs, clocks, partition metadata, local
outbox rows, dependencies, or recovery metadata.
