# Hybrid recovery after database restoration

[Return to the docs index](README.md#deploy-and-operate) · [Restore runbook](restores.md#restore-procedure) · [Recovery example](../README.md#postgresql-snapshot-recovery)

> Status: client recovery and bounded PostgreSQL authoritative snapshots are
> implemented. Other authoritative adapters remain unsupported and fail closed.

## Release support policy

| Gateway adapter | Automatic authoritative snapshot recovery |
| --- | --- |
| PostgreSQL | Supported when explicitly configured with a stable `snapshot_projection` and the documented writer restrictions. |
| MySQL | Unsupported; snapshot operations raise `SnapshotUnsupported`. Ordinary synchronization remains supported. |
| MongoDB | Unsupported; snapshot operations raise `SnapshotUnsupported`. Ordinary synchronization remains supported. |
| SQLite/custom gateway stores | Unsupported unless the store implements and verifies the snapshot contract. |

This release intentionally chooses PostgreSQL-only recovery. It does not enable
history pruning; all synchronization metadata continues to grow until a
separately verified retention implementation is available.

Hybrid recovery automatically repairs state only when the SDK can prove what
happened. It pauses and asks the application or operator whenever replay could
duplicate a write, discard data, or choose between conflicting versions.

## Outbox behavior during recovery

Recovery rebuilds inferred prerequisites for unsent writes within the same
transaction as replica promotion. Prerequisites must precede their dependents
in the outbox. A self-reference in the record does not make its own mutation
a prerequisite. If rebuilding would require a later mutation, the earlier
write keeps its body and existing edges in a recovery hold. Its `last_error`
starts with `recovery_dependency_order:`. Dependent work still waits and
independent eligible work can proceed. A malformed active graph already in
the database aborts promotion and leaves the previous replica and recovery
state available.

| Local state | Behavior |
| --- | --- |
| No pending mutations | Verify and atomically install the snapshot, its epoch, and its cursor. |
| Pending and never dispatched | Preserve the mutation ID and explicit dependencies. Check record existence and base version against the snapshot and rebuild inferred dependencies. Hold conflicting work. |
| Dispatched without an authoritative result | Hold the mutation. Reconciliation requires matching history and, for an applied result, the verified effect in the recovered replica. |
| Applied acknowledgement with a possible missing effect | Retain the result and expose the mutation as potential data loss. Dependent work remains blocked while the effect is unverified. |
| Interrupted snapshot download | Keep the active replica and recovery marker. Resume matching staged pages when possible or restart staging on a new session. |

A missing history entry is ambiguous after a restore. The restore itself may
have removed the earlier write and its result.

## PostgreSQL snapshot support

PostgreSQL gateways can opt in with a stable `snapshot_projection` when built
from `SQLAlchemyConfig`. Snapshot capture takes the scope's feed-head lock and
materializes registered table rows, versions, an immutable session, and its
retention pin in one repeatable-read transaction. Sessions survive gateway
restart, are shared idempotently within their scope, and expire after a bounded
TTL. Closing a session is advisory because another recovering client may be
using the same immutable artifact; expired sessions, rows, and pins are removed
lazily by later snapshot operations.

The session quota serializes captures across PostgreSQL partitions. Continuation
tokens belong to their issuing sessions. Keep gateway binaries on one version
and allow older sessions to expire before retrying a recovery started with a
numeric token.

SQLite staging accepts up to 100,000 records and 64 MiB of serialized records.
Recovery holds survive restart and reject ordinary queue release. Once
promotion succeeds, `SyncClient.reconcile_uncertain()` can settle transmitted
mutations using matching authoritative history and locally verified effects.

This support assumes registered application rows are changed through the
gateway, or that outside writers are quiesced during capture. A row without
authoritative SDK version metadata makes capture fail closed. Snapshot count,
size, and concurrent-session limits are deliberately bounded. MySQL, MongoDB,
custom SQL bindings, and SQLite gateway snapshot materialization remain
unsupported; ordinary synchronization continues to work on those adapters.

Retention pins are durable coordination metadata only. Change-feed and
processed-mutation pruning remain disabled: no history is deleted based on a
snapshot or pin until retention-floor coordination is separately implemented
and verified.

## Recover a device

1. Follow the [database restore runbook](restores.md) and rotate the server epoch.
2. Keep the device database. When sync reports `RecoveryRequired`, call
   `await client.recover(projection="your-projection")` using the gateway's
   configured projection and the same authenticated device scope.
3. Inspect `store.recovery_potential_data_loss` and the
   [outbox diagnostics](scheduling.md). Use
   `await client.reconcile_uncertain()` to settle transmissions for which
   the gateway can verify identity, outcome, and effect.
4. Resume `sync_once()` or `run()` after successful promotion. Held mutations
   stay ineligible. Application conflicts and potential lost effects require
   an operator or application decision.

Recovery pages are checked for session identity, sequence, bounds, and
integrity. A failed download cannot partially replace the active replica.
Promotion adopts the epoch and cursor, preserves results and pending IDs,
and records holds in the same SQLite transaction.

## Sustained recovery evidence

A 30-minute PostgreSQL soak on a shared GitHub Actions runner committed
180,800 writes, completed three recoveries including initialization, and
passed five state audits on development candidate `f41e079`.
[Candidate qualification](qualification-evidence.md#integrated-candidate-f41e079) · [Hosted workflow and artifacts](https://github.com/VivekReddy10-08-2004/sync-sdk/actions/runs/48215051238) · [Isolated PostgreSQL reliability lab](postgresql-reliability-lab.md)

## Support limits

Recovery covers a single device scope. An operator must rotate the database
epoch after every restore. Reconstructing lost acknowledged writes requires
authoritative evidence and remains an application recovery task. A snapshot
session does not authorize feed pruning.

Adapter-specific follow-ups are tracked in
[MySQL issue #20](https://github.com/VivekReddy10-08-2004/sync-sdk/issues/20) and
[MongoDB issue #21](https://github.com/VivekReddy10-08-2004/sync-sdk/issues/21).
