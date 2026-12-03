# Retention and replay contract

Sync-SDK does not automatically prune synchronization history yet. This is
intentional: deleting history before snapshot recovery exists could make an
offline client silently skip changes or make an old mutation ID execute twice.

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
promote the recovered replica atomically. This error and pruning mechanism are
not active in the current milestone.

## Current diagnostics

`SQLiteStore.storage_growth()` reports local database bytes, total and
acknowledged outbox mutations, and dependency rows. SQLAlchemy and MongoDB
gateway stores expose async `storage_growth()` counters for change-feed entries,
processed mutations, and relay checkpoints. These methods expose counts only;
they never include mutation payloads and never delete records.

Operators should alert on sustained growth and capacity, but must not use these
counters as authorization to delete history. Snapshot recovery, replay-boundary
enforcement, and safe compaction are a subsequent milestone.
