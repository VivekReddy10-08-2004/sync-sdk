# Sync contracts and failure taxonomy

This page records the guarantees Sync SDK provides and how each kind of
failure behaves. It describes 0.2.0 plus the outbox scheduling on the
`queueing-support` branch and the restore detection on the `restore-epochs`
branch. Planned work (diagnostics, event streaming,
partitioning) must keep these guarantees or change them explicitly
in a versioned contract.

Every statement here is checked against the source and the test suite at the
time of writing. File references point to the code that implements the rule.

## Device-side contracts

| Contract | Behavior | Source |
| --- | --- | --- |
| Durable enqueue | `enqueue()` commits the mutation to the SQLite outbox before returning. | `src/sync_sdk/store.py` |
| Immutable mutation IDs | Re-enqueuing an ID with the same body is a no-op; a different body raises `ValueError`. | `SQLiteStore.enqueue` |
| Database identity | A local file is bound to one `client_id`; opening it with another raises `ValueError`. | `SQLiteStore.__init__` |
| Scheduled dispatch | `pending()` returns eligible mutations. With default enqueue options that is enqueue order; order within a record never changes. See [scheduling](scheduling.md). | `SQLiteStore.pending`, `scheduling/policy.py` |
| Dispatch record | The client records each dispatch before network I/O; a dispatched mutation cannot be cancelled. | `SyncClient.sync_once`, `SQLiteStore.mark_dispatched` |
| Admission | With `max_pending`, a new mutation beyond the limit raises `QueueFull`; an accepted one can always be re-enqueued. | `SQLiteStore.enqueue` |
| Atomic acknowledgement | All results of a batch are persisted in one transaction; only `pending` and `quarantined` rows change. | `SQLiteStore.acknowledge` |
| Acknowledgement check | The result IDs must equal the submitted IDs, or the batch is not acknowledged. | `SyncClient.sync_once` |
| Atomic pull page | Records, deletes, the new cursor, and (with the first page from an epoch-aware gateway) the gateway's epoch commit together. | `SQLiteStore.apply_page` |
| History check | A pulled page must carry the saved epoch, and its `high_water` must not be below the cursor. Otherwise `RecoveryRequired` is persisted and raised and nothing is applied. See [restores](restores.md). | `SQLiteStore.apply_page`, `ports.page_divergence` |
| Stopped on divergence | While a recovery state is persisted, `sync_once()` raises `RecoveryRequired` without network I/O. Pending mutations, records, the cursor, and the epoch are never reset. | `SyncClient.sync_once`, `SQLiteStore.require_recovery` |
| Feed validation | Sequences must exceed the cursor and strictly increase; `page.cursor` must equal the last sequence; `has_more` with no changes is invalid. | `SQLiteStore.apply_page` |
| Bounded work | One `sync_once()` sends at most `max_batches` batches of `batch_size` (1–1000) and pulls at most `max_batches` pages. | `SyncClient` |
| Non-blocking async storage | SQLite work performed by `sync_once()` and `enqueue_async()` runs on one bounded serialized worker connection. | `SQLiteStore.run_async` |
| Single worker | One `SyncClient` serializes its cycles with an `asyncio.Lock`; use one worker per local file. | `SyncClient`, `LocalStore` |

## Gateway contracts

| Contract | Behavior | Source |
| --- | --- | --- |
| Atomic batch | One storage transaction per pushed batch. Any exception rolls back business rows, versions, change entries, and results. | `SyncGateway.apply_mutations` |
| Idempotent replay | A known `mutation_id` returns its saved result only when its stored client and canonical mutation fingerprint match. Incompatible reuse raises `MutationIdentityConflict` without writing. | `SyncGateway._apply_mutation` |
| Registration | Unregistered entities and payloads that fail the entity schema are `rejected`; the result is saved. | `SyncGateway._apply_mutation` |
| Optimistic versions | The default policy returns `conflict` when `base_version` is set and differs from the stored version. `base_version=None` skips the check. | `registry.optimistic_version` |
| Pre-write rejection | A binding may raise `MutationRejected` only before it writes; the gateway saves a `rejected` result. | `ports.MutationRejected` |
| Versions survive deletes | Version rows are kept after a delete, so a recreated row continues the version sequence. | SQL and MongoDB adapters |
| Commit-ordered feed | A single clock row (SQL: `SELECT … FOR UPDATE`, SQLite: `BEGIN IMMEDIATE`) or clock document (MongoDB) serializes writers, so a later cursor never hides an earlier commit. | `_lock_clock`, `MongoDBStore.transaction` |
| Pull bounds | `cursor >= 0` and `1 <= limit <= 1000`; `has_more` is computed by reading `limit + 1` rows. | `SyncGateway.get_changes`, adapters |
| Database epoch | Stored in the clock row or document. Initialization sets it, restarts keep it, and only `rotate_sync_epoch` or `rotate_mongodb_epoch` replaces it. The gateway refuses to serve without one. | SQL and MongoDB adapters |
| History check | A push or pull whose `epoch` differs from the database's, or whose `cursor` exceeds the latest committed sequence, raises `RecoveryRequired`. For pushes the check runs under the write lock before any mutation is applied. Every page carries `epoch` and `high_water`. | `SyncGateway`, `create_sync_router` |

## Retry policy

A `RetryableError` from the transport schedules a connection-wide retry and
stores it durably:

```text
ceiling  = min(backoff_cap, backoff_base * 2 ** min(attempts, 30))
backoff  = ceiling * (0.5 + 0.5 * jitter())
delay    = max(min(retry_after, max_retry_after), backoff)
if 0 < retry_after <= max_retry_after and retry_after >= backoff:
    delay = min(delay + min(1, delay / 2) * jitter(), max_retry_after)
retry_at = clock() + delay
```

When the server's hint wins, up to one second of jitter is added (never
subtracted), because HTTP `Retry-After` is whole seconds and clients rejected
together would otherwise return together. `sync_sdk.client.retry_delay`
computes this; the reconnection simulator calls the same function.

While `retry_at` is in the future, `sync_once()` returns without network I/O. A
successful cycle resets the state to `(0, 0)`. This retry state is global to
the local file. Per-mutation delays are separate: `SQLiteStore.defer()` sets a
mutation's `not_before` and counts its `attempts` (see
[scheduling](scheduling.md#delay-and-per-mutation-retry)).

Generated retry delays persist their original duration and scheduling time.
Within a process, elapsed time uses a monotonic clock; after restart, backward
wall-clock movement cannot increase the original delay. This correction does
not shorten developer-defined `not_before` scheduling deadlines.

The HTTP transport maps failures as follows:

| Failure | `RetryableError.reason` | Retried |
| --- | --- | --- |
| `httpx.TransportError` (connect, read timeout, …) | `connection` | Yes |
| HTTP 408 | `timeout` | Yes, honoring `Retry-After` |
| HTTP 429 | `rate_limit` | Yes, honoring `Retry-After` |
| HTTP 5xx | `server` | Yes, honoring `Retry-After` |
| HTTP 409 with `detail.code` `sync.recovery_required` | — (`RecoveryRequired` propagates and is persisted) | No |
| Other HTTP 4xx | — (`httpx.HTTPStatusError` propagates) | No |

`Retry-After` accepts seconds or an HTTP date. Invalid, negative, or
non-finite values count as zero.

## Failure taxonomy

| # | Class | Examples | What the SDK does | Durable effect | Who acts |
| --- | --- | --- | --- | --- | --- |
| F1 | Transient transport | Offline, DNS failure, 408, 429, 5xx | Raises `RetryableError`; schedules backoff | Outbox and cursor unchanged | Nobody; retries automatically |
| F1a | Invalid successful response | HTML, invalid JSON/schema, mismatched acknowledgements | Raises retryable `ProtocolError`; schedules bounded backoff | Outbox and cursor unchanged | Gateway/operator after repeated diagnostics |
| F2 | Ambiguous commit | Response lost after the gateway committed | Treated as F1 | Same IDs are replayed; gateway returns saved results | Nobody |
| F3 | Cancellation | Task cancelled during push or pull | `CancelledError` propagates | Unacknowledged work stays pending; replay is idempotent | Caller restarts the worker |
| F4 | Permanent request failure | 401, 403, 404, 422 | `HTTPStatusError` propagates; no retry is scheduled; `run()` stops | Outbox unchanged | Developer fixes auth, routing, or contract |
| F5 | Protocol violation | Mismatched acknowledgements; invalid feed checkpoint | `ValueError`; nothing is persisted | Outbox and cursor unchanged | Developer fixes the gateway or transport |
| F6 | Per-mutation outcome | `conflict`, `rejected` | Stored as the mutation's result | Mutation leaves the outbox; not retried | Application resolves the conflict or rejection |
| F7 | Gateway storage failure | SQLite `database is locked`, unclassified SQL constraint error, MongoDB transient transaction error | Batch rolls back. MongoDB transient errors become `RetryableError(reason="storage")`. SQL errors propagate: over HTTP the gateway answers 500, which the client retries as F1; with `DirectTransport` the exception reaches the caller | No partial writes | Operator for capacity; developer for constraint errors |
| F8 | Poison batch | A binding raises a non-`MutationRejected` error for one mutation (for example, a missing binding or custom constraint failure) | The whole batch rolls back on every attempt. `TableBinding` checks declared foreign-key targets first, so a missing target is instead an F6 rejection | Every later mutation is blocked behind an unclassified failure | Developer: `quarantine()` or `defer()` the mutation once identified; there is no automatic detection |
| F9 | Configuration error | Metadata not initialized; wrong `client_id`; reused mutation ID with a new body | `RuntimeError` or `ValueError` | No changes | Developer |
| F10 | Telemetry failure | Exporter raises | Suppressed by `SafeTelemetry` | None | Operator, if monitoring matters |
| F11 | History divergence | Gateway database restored or replaced: epoch changed, cursor beyond the latest committed change, or epoch withdrawn | `RecoveryRequired`; sync stops, also across restarts, and is never retried | Recovery state persisted; outbox, records, cursor, and epoch unchanged | Operator rotates the epoch after every restore; application reconciles the client (see [restores](restores.md)) |

### Known gaps

These behaviors motivate the planned branches listed in
[`implementation/README.md`](implementation/README.md).

- **Head-of-line blocking (F8).** A single bad mutation still blocks the queue
  until someone identifies it. `quarantine()`, `defer()`, and declared
  dependencies (see [scheduling](scheduling.md)) contain it once identified.
- **Legacy replay identity.** Processed rows created before fingerprints can
  verify their stored `client_id`, but their original payload is unavailable.
  They retain that explicit compatibility limitation.
- **Shared clock.** Every gateway write serializes on one clock row or document.
  SQLite fails under concurrent writers (see [benchmarks](benchmarks.md));
  PostgreSQL and MySQL stay correct but do not scale writes horizontally.
- **No incident capture.** Failures produce spans and counters, but no
  structured, sanitized incident record.
- **No downstream events.** Committed changes are only available to devices
  through the pull feed.
- **Restores (F11).** A restore without an epoch rotation is detected only
  while the client's cursor is beyond the restored head. Older transports,
  stores, and servers get weaker checks. Recovery after detection is manual.
  See [restores](restores.md#guarantees).
