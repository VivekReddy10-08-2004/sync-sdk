# Outbox scheduling

[Return to the docs index](README.md#integrate-a-client-and-gateway) · [Worker example](#continuous-worker-and-asynchronous-enqueue) · [Sync contracts](contracts.md)

`SQLiteStore` decides which pending mutations to send, and in what order. With
default options, eligible mutations go out in enqueue order. Applications can declare
prerequisites, prioritize independent work, delay work, and hold or drop
mutations that need attention.

## Eligibility

A pending mutation is sent only when all of these hold:

1. Every mutation it **depends on** has the result `applied`.
2. Its **`not_before`** time has passed.
3. Every earlier pending mutation for the **same record** (`entity`,
   `entity_id`) is also eligible. Order within a record never changes.

`SQLiteStore.summary()` reports how many mutations are in each state:

| State | Meaning |
| --- | --- |
| `ready` | Eligible now. |
| `deferred` | Waiting for its `not_before` time. |
| `blocked` | A prerequisite is not applied yet. |
| `queued_behind` | An earlier mutation for the same record is not eligible. |
| `quarantined` | Held for resolution. Holds later mutations for its record. |
| `stalled` | Pending, and cannot be sent until someone acts (also counted as `blocked` or `queued_behind`). |
| `dependency_failed` | Pending and transitively held by a terminal prerequisite failure. |
| `dispatched_unacknowledged` | Sent at least once with no result; it may have committed. |

Among eligible mutations of different records, the next one sent has the
highest effective priority, then the earliest enqueue position.

## Declare prerequisites

Mutations of different records are independent unless you say otherwise.
For ordinary foreign keys, register the relationship once and the SQLite
outbox adds a dependency when it finds an earlier pending create or update:

```python
sdk.register_entity(
    name="order",
    foreign_keys={"customer_id": "customer.id"},
)
customer = sdk.enqueue(entity="customer", entity_id="10", operation="create")
order = sdk.enqueue(entity="order", entity_id="50", operation="create",
                    payload={"customer_id": 10}, priority=100)
```

Here `customer.id` means the customer's SDK `entity_id`. Registration is
persisted in the local database and restored after restart. Repeating the same
registration is a no-op; changing it requires a higher schema `version`.
Inference and enqueue are one SQLite transaction. If the customer is already
in local records, or no matching pending parent write is found, no dependency
is inferred because the customer may already exist remotely.

Composite keys use `ForeignKey` and compare every field without stringifying
their values:

```python
from sync_sdk import ForeignKey

sdk.register_entity(
    name="order",
    foreign_keys=[ForeignKey(
        fields=("tenant_id", "customer_id"),
        entity="customer",
        target_fields=("tenant_id", "customer_id"),
    )],
    version=2,
)
```

For the default `on_delete="restrict"`, a pending parent deletion is made
dependent on already-enqueued child deletes or updates that remove a locally
known reference. `cascade` and `set_null` rely on the configured database
action. The SDK never invents destructive child writes, and the gateway still
validates relationships not visible in local records. Enqueueing a new
reference to a parent with a pending deletion is rejected atomically.

When one write needs another to commit first, for example an order that
references a customer through an application rule, declare it explicitly:

```python
customer = sdk.enqueue(entity="customer", entity_id="c1", operation="create",
                       payload={"name": "Ada"})
order = sdk.enqueue(entity="order", entity_id="o1", operation="create",
                    payload={"customer_id": "c1"},
                    depends_on=[customer.mutation_id])
```

A prerequisite must already be in the outbox, so cycles cannot form. A
dependent is sent only after its prerequisite's result is persisted, so the
two are never in the same batch. One `sync_once()` call can still send both,
in consecutive batches.

If a prerequisite ends in `conflict` or `rejected`, or is cancelled, the
dependent stays pending and is reported by `SQLiteStore.blocked()` with
`needs_resolution=True`. The flag is transitive: it is also set when a
prerequisite is still pending but is itself stalled, for example because it
depends on a failed mutation or waits behind a quarantined one. A prerequisite
that is only waiting for its `not_before` time does not set it. The SDK never
guesses: resolve the conflict, then cancel the dependent and enqueue a
replacement if needed.

`BlockedMutation.state` becomes `dependency_failed`, and
`BlockedMutation.dependency_failures` reports terminal root prerequisites and
their available failure messages. `SQLiteStore.diagnostics()` returns
payload-free details for every mutation: scheduling state, original/effective
priority, explicit/inferred dependencies, unresolved prerequisites, retry and
dispatch counts, delays, waiting time, last error, and schema version.

> Without `depends_on`, priorities, `not_before`, `defer()`, and
> `max_per_scope` may reorder mutations of different records. Register or
> declare every cross-record prerequisite before using them. SQL table
> bindings reject a mutation whose declared foreign-key target is missing, but
> they cannot delay and retry it after the target arrives; registration or
> `depends_on` provides that ordering.

## Prioritize and share capacity

```python
from sync_sdk import SchedulingPolicy, SQLiteStore

store = SQLiteStore(
    "device.db",
    client_id="device-1",
    policy=SchedulingPolicy(aging_interval=30, max_per_scope=50),
)
sdk.enqueue(entity="alert", entity_id="a1", operation="create",
            payload={...}, priority=10, scope="tenant-7")
```

- `priority` (integer, default 0): higher goes first among independent work.
- `aging_interval`: every that many seconds of waiting adds 1 to a mutation's
  effective priority, so low-priority work cannot starve.
- `scope` (default: the entity name) and `max_per_scope`: at most that many
  mutations from one scope per batch, so one producer cannot fill every batch.

Priority never overrides record order or dependencies. A blocked high-priority
mutation temporarily lends its effective priority to unresolved prerequisites,
transitively, and to earlier writes for the same record. The assigned priority
is not changed; inheritance is recalculated after every queue state change.

## Delay and per-mutation retry

`not_before` is a wall-clock timestamp from the store's clock
(`time.time()` unless you pass `clock=`):

```python
sdk.enqueue(entity="report", entity_id="r1", operation="create",
            payload={...}, not_before=time.time() + 300)
```

Connection-wide failures still use the client's durable backoff (see
[contracts](contracts.md#retry-policy)). When the application knows that a
specific mutation should wait, for example because a related service is rate
limited, defer only that mutation:

```python
store.defer([mutation_id], until=time.time() + 60, error="E_UPSTREAM_LIMIT")
```

Each `defer()` adds 1 to the mutation's `attempts` and records `error` as
`last_error`.

## Hold, release, and cancel

| Call | Allowed when | Effect |
| --- | --- | --- |
| `quarantine(id, reason=...)` | Pending | Kept but never sent. Later mutations for the record, and dependents, wait. |
| `release(id)` | Quarantined | Returns to the schedule. |
| `cancel(id)` | Pending or quarantined, and **never dispatched** | Becomes `cancelled`; never sent. |

SQLite selects eligible mutations and records their dispatch claims in the
same transaction. Cancellation succeeds only if it wins that transaction.
A claimed mutation may already have committed, so cancellation is refused.
A late result can still settle a quarantined mutation.

## HTTP batch limits

SQLite loads scheduling metadata before choosing a batch. It then loads and
validates only the selected bodies inside the atomic dispatch claim. Body
corruption in an unselected row is detected when that body is read for
dispatch, dependency inference, or recovery. An active dependency pointing
to a missing, identical, or later row raises `OutboxDependencyError` before
any claim is marked. Queue diagnostics also raise that bounded, payload-free
error, with code `outbox_dependency_integrity`.

HTTP batches honor both `SyncClient(batch_size=...)` and the serialized JSON
body size. The client and FastAPI router both default to 8 MiB. Set a smaller
limit with `HTTPTransport(http, max_request_bytes=...)` when a gateway or
proxy has a lower cap.

SQLite durably quarantines an individual mutation above the configured limit
with a `request_too_large` reason. Its record and dependents stay blocked
while unrelated work can continue. If the server returns HTTP 413 on a batch,
the client lowers its push batch count for the lifetime of that client and
retries using the same mutation IDs. A 413 on a single mutation also
quarantines it in SQLite. The client retains dispatch history because an
earlier attempt may have committed.

Inspect held items with `store.diagnostics()`. For an unsent item, cancel it
and enqueue a replacement, or raise the limit and release the original item.
For an item with a dispatch history, use `await client.reconcile_uncertain()`
to check for an authoritative outcome.

## Inspect queue details

`store.diagnostics()` and `store.blocked()` return list-compatible diagnostic
pages. The detailed read is limited to 2,048 outbox rows and 4,096 explicit or
inferred edges, with at most 16 failure causes per record and a 1 MiB JSON
budget. It uses a WAL read transaction. Small complete graphs retain exact
scheduling details. Large or paged graphs show direct prerequisites with
`scheduling_state="unavailable"` where eligibility could not be derived.
Only complete pages establish an exhaustive result, including for an empty
blocked list. These previews have no effect on dispatch decisions.

```python
page = store.diagnostics(limit=100)
print(page.complete, page.truncation_reasons)
if page.next_position is not None:
    next_page = store.diagnostics(limit=100, after_position=page.next_position)
wire = page.to_dict()
```

Use `to_dict()` when exporting the result so coverage travels with its records.
Each page sees its own SQLite snapshot. A continuation can observe changes
from intervening writes. Diagnostic messages are clipped and credential
patterns redacted. Keep raw payloads and secrets out of application errors.

## Admission limit

```python
store = SQLiteStore("device.db", client_id="device-1", max_pending=10_000)
```

When pending plus quarantined mutations reach `max_pending`, `enqueue()`
raises `QueueFull` and stores nothing. Re-enqueuing a mutation that was
already accepted succeeds, so retrying the same call is safe.

## Continuous worker and asynchronous enqueue

Run one `SyncClient.run(poll_interval=1)` task per local store. Enqueue through
that client to wake the worker after the durable commit. Multiple commits can
share one wakeup. The worker polls for remote changes and writes made directly
through the store. A saved retry deadline still gates network attempts.

Use `await client.enqueue_async(...)` to perform SQLite work on the serialized
store worker. The call waits for local persistence. If the caller cancels after
submission, the SQLite operation can still commit and wake the sync worker.
The worker accepts up to 256 submitted operations and waits for capacity under
load. Synchronous `enqueue()`, direct reads, and store close can block the
calling thread. Cancel and await the sync task before closing its resources.

With a scripted transport, the development candidate measured 3.87 ms p50
and 6.80 ms p99 from durable commit to idle dispatch. The interruption
scenario reached 265.65 ms p99, including time spent offline and waiting for
retry. Every candidate scenario drained its queue.
[Candidate results](qualification-evidence.md#candidate-worker-dispatch) · [Earlier polling comparison](qualification-evidence.md#event-driven-sync-worker) · [Grafana queue and retry panels](observability.md#local-grafana-test-results)

## Upgrading an existing database

Opening a 0.2.0 database upgrades its outbox in one transaction: it adds the
scheduling columns and the `outbox_dependencies` table, and fills in
`entity`, `entity_id`, and `scope` for existing rows. Pending mutations keep
their IDs and order, and they are treated as enqueued at the moment of the
upgrade.

0.2.0 code can still open an upgraded file. Rows it writes have no
scheduling columns; the next open by this version fills them in. A file whose
outbox schema is newer than this version supports is refused, not modified.

## Limits

- One scheduler and one sync worker per local file. There are no leases or
  multi-process claims.
- `pending()`, `summary()`, and `blocked()` load every pending and quarantined
  row to evaluate the rules. This suits device-sized queues: with 10,000 queued
  mutations, `pending(100)` took about 280 ms on a workstation. Very large
  backlogs need incremental indexes.
- For other poison batches (failure class F8 in [contracts](contracts.md)),
  use `quarantine()` or `defer()` once the cause is known.
- Per-mutation delays follow `not_before`. Host-defined periodic jobs and
  adaptive scheduling policies are outside the outbox scheduler.
