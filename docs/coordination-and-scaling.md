# Distributed coordination and scalability: current status

This page records what Sync SDK does today to coordinate concurrent writers,
gateway processes, event relays, and devices, and what is known about how it
scales. It describes the code at the top of the roadmap branch stack
(`reliability-resources`, commit `f748884`), which includes every earlier
roadmap branch. None of it is merged into `master` yet.

> **Update:** the `tenant-isolation` working tree implements the opt-in
> tenant-partitioned mode that addresses the single-clock limit described
> here. See [scalability-implementation.md](scalability-implementation.md).
> The status below describes single-partition mode, which is unchanged.

Status labels used below:

| Label | Meaning |
| --- | --- |
| **Implemented** | In the code and covered by tests that run locally or in CI. |
| **Partial** | Implemented with a documented restriction, or correct but not tested under the conditions that matter. |
| **Building blocks** | Pure, tested components that nothing uses yet. |
| **Not implemented** | Designed or planned only. |

## Summary

| Area | Status | Where |
| --- | --- | --- |
| Serialized gateway writes with a gap-free change feed | Implemented | `adapters/sqlalchemy.py`, `adapters/mongodb.py` |
| Several gateway processes on one SQL database | Implemented | Database row lock |
| Several gateway processes on one MongoDB database | Partial: correct by design, untested | Write conflicts on the clock document |
| Concurrent edits to the same record | Implemented | Optimistic `base_version` checks |
| Duplicate and replayed mutations | Implemented | Processed-mutation IDs and fingerprints |
| History coordination after restores | Implemented (detection only) | [restores](restores.md) |
| Event relay to Kafka | Implemented, single instance per name | [events](events.md) |
| Relay ownership, leases, and fencing | Not implemented | — |
| Device-side concurrency | Implemented, one worker per local file | `store.py`, `client.py` |
| Request and backlog bounds | Implemented | `gateway.py`, `integrations/fastapi.py`, `store.py` |
| Partitioned sync | Building blocks | [partitioning](partitioning.md) |
| Horizontal write scaling | Not implemented | — |
| History retention and pruning | Not implemented (growth counters only) | [retention](retention.md) |

The short version: the SDK coordinates writers correctly by **serializing them
through one clock per gateway database**. That makes the change feed simple
and safe, and it is also the throughput ceiling. Measured write throughput
stays flat as concurrency rises. Partitioning is the planned way past that
ceiling, and only its building blocks exist.

## 1. Gateway write coordination

### How it works

Every gateway write transaction, and every change-capture scan, first takes
an exclusive lock on the single clock row or document. Under that lock it
reads the latest sequence and the database epoch, applies the batch, appends
change-log entries with the next sequence numbers, and commits.

| Backend | Lock |
| --- | --- |
| PostgreSQL, MySQL | `SELECT … FOR UPDATE` on `sync_clock` row 1. |
| SQLite | `BEGIN IMMEDIATE`, then the same select. |
| MongoDB | An in-process `asyncio.Lock`, then a snapshot transaction that increments `lock_epoch` on the clock document, so concurrent transactions from other processes hit a write conflict. |

Because a transaction cannot take the next sequence until the previous holder
has committed, commit order equals sequence order. Readers therefore always
see a contiguous prefix of the feed, and a device that saves cursor *N* can
never miss a change numbered below *N* that commits later. Pulls take no lock.

### Several gateway processes

- **SQL:** the lock is held by the database, so any number of gateway
  processes or hosts can share one database. They queue on the row lock.
  Deadlocks, serialization failures, and SQLite busy errors become
  `RetryableError`.
- **MongoDB:** the `asyncio.Lock` serializes only within one `MongoDBStore`
  instance. Across processes, the `lock_epoch` increment makes concurrent
  transactions conflict; the losing one is aborted with a
  `TransientTransactionError` and surfaces as `RetryableError`. This is
  correct by design but has no multi-process test or benchmark: the CI
  benchmark runs one process (see [benchmarks](benchmarks.md)).

### Retry signaling across HTTP

When the gateway raises `RetryableError` for a storage conflict, the FastAPI
router has no handler for it, so the client receives HTTP 500. `HTTPTransport`
retries 5xx responses, so the outcome is still a retry, but the gateway's
`retry_after=0.1` hint is lost and the client falls back to its own backoff.
`DirectTransport` passes the error through unchanged. This was found while
writing this page and is not yet fixed.

## 2. Conflict and replay coordination

| Mechanism | Status | Detail |
| --- | --- | --- |
| Optimistic concurrency | Implemented | Updates and deletes carry `base_version`. Two concurrent updates from the same base produce one `applied` and one `conflict`; this is tested live on PostgreSQL, MySQL, and MongoDB. |
| Atomic batches | Implemented | A batch commits or rolls back as a whole, together with its change-log entries and results. |
| Idempotent replay | Implemented | Each processed mutation ID is stored with its result. A retry returns the saved result instead of applying again. |
| Replay identity | Implemented | A versioned SHA-256 fingerprint of the mutation is stored. Reusing an ID with different content, or from another client, raises `MutationIdentityConflict` (HTTP 409). Rows from before the fingerprint migration are accepted only from the same client. |
| Concurrent duplicates | Implemented | Two concurrent sends of the same ID serialize on the clock lock; the second sees the first's result. |

## 3. History coordination after restores

Implemented on `restore-epochs` (milestone 1, detection). Each gateway database
has a persistent epoch, rotated explicitly after a restore. Clients send their
epoch and cursor on every push and pull; the gateway checks them under the
write lock and answers a mismatch, or a cursor beyond the latest committed
change, with `RecoveryRequired` (HTTP 409). Rotation takes the same lock, so
it is serialized against in-flight batches.

Automatic recovery (milestone 2) is not implemented; see
[hybrid recovery](hybrid-recovery.md). A restore without rotation goes
undetected once new writes overtake a client's cursor.

## 4. Event relay coordination

| Property | Status | Detail |
| --- | --- | --- |
| No dual write | Implemented | The committed change log is the outbox; the relay reads it after commit. |
| At-least-once delivery | Implemented | Checkpoints are saved only after broker acknowledgement. Deterministic `event_id`s let consumers deduplicate. |
| Partial progress | Implemented | `PublishFailed(acknowledged=n)` advances the checkpoint past the acknowledged events only. |
| Monotonic checkpoints | Implemented | SQL uses a row lock, MongoDB majority reads and writes; both refuse to move backwards. |
| Per-key order | Implemented | `KafkaPublisher` sends one event at a time and waits for each acknowledgement. |
| Restore awareness | Implemented | Event IDs include the epoch; `run()` stops on `RecoveryRequired`. |
| One relay per name | **Not enforced** | The docs require one running `EventRelay` per `name`. Nothing prevents two. Two relays with the same name would publish duplicates; the regression check stops either from moving the checkpoint backwards. |
| Leases and fencing | Not implemented | No ownership lease, heartbeat, or fencing token for relays. High availability means an external supervisor that guarantees a single instance. |

Throughput is limited by design: one event in flight per relay, and polling
with an idle latency of about `interval`. Several relays with different names
can read the same log independently, for example one per topic group.

## 5. Device-side coordination

| Property | Status | Detail |
| --- | --- | --- |
| One sync at a time | Implemented | `SyncClient` holds an `asyncio.Lock` around `sync_once()`. |
| Off-loop storage | Implemented | Store calls during sync run on one serialized SQLite worker connection with a queue of 256 operations; `enqueue_async()` uses the same worker. |
| Atomic pull pages | Implemented | Records, cursor, and epoch commit in one SQLite transaction. Verified with child-process kill tests. |
| Bounded backlog | Implemented | `SQLiteStore(max_pending=…)` raises `QueueFull` instead of growing without limit. |
| Dependency scheduling | Implemented | Explicit and inferred dependencies; a mutation waits for the ones it depends on. |
| Several processes on one local file | Not supported | One scheduler and one sync worker per file; no leases or multi-process claims. |

Scheduling loads all pending rows to evaluate its rules. With 10,000 queued
mutations, `pending(100)` took about 280 ms on a workstation
([scheduling](scheduling.md#limits)). This suits device-sized queues, not
very large backlogs.

## 6. Request and resource bounds

| Bound | Value | Enforced by |
| --- | --- | --- |
| Mutations per push | 1,000 | `SyncGateway` (before opening a transaction) and the FastAPI request model |
| Request body | 8 MiB by default (`max_request_bytes`) | FastAPI route, including bodies without `Content-Length` |
| Pull page size | 1 to 1,000 (default 100) | `SyncGateway.get_changes` and the FastAPI query |
| Relay page size | 1 to 1,000 | `EventRelay` |
| Server `Retry-After` honored | At most `max_retry_after` (1 hour by default) | `SyncClient` |
| Local worker queue | 256 operations | `SQLiteStore` worker |

## 7. Partitioned sync

Building blocks only, on the `partitioning` branch, in
`sync_sdk.partitioning`:

- `PartitionRouter` keeps each atomic batch in one partition chosen from the
  authenticated principal and rejects cross-partition batches.
- `stable_partition()` hashes keys deterministically with BLAKE2b.
- `OwnershipMap` assigns one writer per partition with an epoch that
  increases on every handoff; `check()` raises `StaleOwner` for a fenced
  token.
- `PartitionedCheckpoint` is a canonical, bounded, untrusted per-partition
  cursor token that refuses offsets from another layout
  (`ResnapshotRequired`).

Nothing in the gateway, the adapters, the client, or the relay uses them, and
no schema has partition columns. Ownership is in memory only; the
[integration plan](partitioning.md#integration-plan) requires the fencing
epoch to be stored and checked in the same database transaction as each
write. The partition key, where the ownership map lives, snapshots for new
devices, and per-partition retention are open decisions.

## 8. Measured scalability

From the [benchmarks](benchmarks.md): one in-process gateway, 1,000 creates in
batches of 100, CI runners with 4 logical CPUs, one run per configuration
(October 15, 2026).

| Backend | Successful mutations/s, concurrency 1 → 8 | p95 batch latency, concurrency 1 → 8 | Failures |
| --- | --- | --- | --- |
| PostgreSQL 16 | 402 → 368 | 264 ms → 2,469 ms | 0 |
| MySQL 8.4 | 348 → 347 (283 at concurrency 2) | 301 ms → 2,322 ms | 0 |
| MongoDB 8.0 | 274 → 270 | 372 ms → 2,962 ms | 0 |

Throughput is flat and latency grows roughly with the number of writers,
which is what one serialized clock predicts. Every run passed its correctness
audit. A local SQLite run at concurrency 8 failed 700 of 1,000 mutations on
lock errors without leaving partial writes; SQLite is a device and test
backend, not a contended gateway backend.

These results show correct handling of contention within one process. They
do not show horizontal scaling, multi-process MongoDB behavior, or sustained
load. The benchmarks page lists the evidence a scaling claim would need.

## 9. Growth and retention

Nothing is pruned: the change log, processed-mutation results, and relay
checkpoints grow without limit. `storage_growth()` on the local store and
both gateway adapters reports row counts for alerting. The
[retention contract](retention.md) defines the conditions for future pruning
(a published snapshot, a minimum replay position, every relay checkpoint at or
past it, and preserved mutation identities). None of that is implemented.

## Gaps, in suggested order

1. **Relay single-instance enforcement.** Add a lease with a fencing token
   stored next to the relay checkpoint, so a second relay with the same name
   stops instead of publishing duplicates.
2. **Storage retries over HTTP.** Map `RetryableError` to HTTP 503 with a
   `Retry-After` header in the FastAPI router, so storage conflicts keep the
   gateway's hint and are not reported as server errors.
3. **Multi-process MongoDB evidence.** Add a test and a benchmark mode with
   several gateway processes on one replica set, to confirm the write-conflict
   path and measure its retry rate.
4. **Partition integration.** Follow the integration plan: partition clocks
   and stored ownership epochs in both adapters, routing and in-transaction
   fencing in the gateway, a token-based pull endpoint, token storage in the
   client, and per-partition relay checkpoints. This is the only planned way
   past the single-clock ceiling.
5. **Scaling evidence.** Sustained, repeated runs at concurrency 1 to 16 with
   published latency targets, as described in the benchmarks page.
6. **Snapshot recovery and retention.** Milestone 2 of restore safety, which
   pruning also depends on.

## Verification of this page

- Code read at `f748884` on `reliability-resources`: the clock lock
  (`_lock_clock`, `MongoDBStore.transaction`), the gateway push and pull
  paths, the FastAPI router, `EventRelay`, `KafkaPublisher`, the checkpoint
  stores, `SQLiteStore`, and `sync_sdk.partitioning`.
- `uv run pytest -q` on that commit: 234 passed, 7 skipped. The skips are
  live PostgreSQL, MySQL, and MongoDB tests, which run in the Database
  adapters workflow.
- Benchmark figures are copied from [benchmarks](benchmarks.md); they were not
  rerun for this page.
- The HTTP 500 mapping in section 1 was reproduced with a scratch script: a
  gateway store that raises `RetryableError(retry_after=0.1)`, served through
  `create_sync_router` over `httpx.ASGITransport`, answered a push with
  `500 Internal Server Error` and no `Retry-After` header. The router handles
  only `RecoveryRequired` and `MutationIdentityConflict`. No repository test
  covers a storage conflict over HTTP.
