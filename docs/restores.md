# Database restores and epochs

[Return to the docs index](README.md#deploy-and-operate) · [PostgreSQL snapshot recovery](hybrid-recovery.md) · [PostgreSQL reliability lab](postgresql-reliability-lab.md)

Restoring a gateway database from a backup rewinds its change log. New writes
then reuse the sequence numbers of the changes that were lost. A client whose
cursor is past the restore point asks for "changes after N", gets an empty or
partial page, and silently diverges: it never receives the changes that reuse
its sequence numbers, and it keeps local records that no longer exist on the
server.

Sync SDK detects this with a **database epoch** and a **high-water check**.
When the gateway's history no longer matches a client's checkpoint, the
client stops with `RecoveryRequired` instead of diverging.

An opted-in PostgreSQL gateway provides authoritative snapshots for
[client recovery](hybrid-recovery.md). See [Recovering a client](#recovering-a-client)
for the recovery path and operator responsibilities.

## How it works

**Epoch.** Every gateway database has an epoch: an opaque label stored in the
`sync_clock` row (SQL) or the clock document (MongoDB). Setup gives the
database its first epoch. It survives restarts and changes only when an
operator rotates it, which must happen after every restore.

**High-water mark.** The latest committed change sequence. A cursor beyond it
cannot come from this database's current history.

**On every pull** the gateway labels the page with its `epoch` and
`high_water`. The client saves the epoch with its first page, in the same
SQLite transaction as that page's records and cursor, and from then on
accepts only pages with the same epoch and a high-water mark at or above its
cursor.

**On every push and pull** the client also sends its saved `epoch` and
`cursor`. The gateway refuses the request if the epoch differs or the cursor
is beyond the high-water mark. For pushes this check runs inside the write
transaction, under the gateway write lock, before any mutation is applied, so
a refused batch writes nothing. Checking pushes matters: otherwise a client
could commit writes based on obsolete state before its next pull revealed the
restore.

**On divergence** the gateway raises `RecoveryRequired`, which
`create_sync_router` sends as HTTP 409:

```json
{
  "detail": {
    "code": "sync.recovery_required",
    "reason": "epoch_changed",
    "message": "The gateway database epoch changed; …",
    "client_epoch": "9f2c41d07a8e4b1c9a37c0e2d5f6b8a1",
    "server_epoch": "0b7e5a2f93c84d61b1e4f7a8c2d9e035",
    "cursor": 1081,
    "high_water": 1040
  }
}
```

`HTTPTransport` turns that response back into `RecoveryRequired`. Any other
409 still raises `httpx.HTTPStatusError`.

| `reason` | Meaning |
| --- | --- |
| `epoch_changed` | The gateway has a different epoch: its database was restored or replaced since the client last synced. |
| `cursor_ahead` | The client's cursor is beyond the gateway's latest committed change: the history moved backwards without an epoch rotation. |
| `epoch_withdrawn` | A gateway that reported epochs stopped reporting them, for example after a downgrade, so the client can no longer verify its history. |
| `scope_changed` | In [tenant-partitioned mode](partitioning.md), the client provides a partition that differs from its authenticated scope or sends a saved cursor without a partition. |
| `layout_changed` | The partition layout version the client saved no longer matches the gateway's. |

In partitioned mode, `rotate_sync_epoch` and `rotate_mongodb_epoch` give every
partition the new epoch in one transaction, so all tenants' clients detect the
restore.

## Restore procedure

Run this whenever a gateway database's history is replaced: a restore from a
backup or snapshot, a point-in-time recovery, or a failover to a replica that
lost committed transactions.

1. Stop every gateway, event relay, and change-capture worker that uses the
   database.
2. Restore the database.
3. Bring the schema up to date: `alembic upgrade head` for the reference app,
   or `initialize_sync_metadata(engine)` /
   `MongoDBConfig.create_collections(database)`.
4. Rotate the epoch:

   ```python
   # SQL
   from sync_sdk.adapters.sqlalchemy import rotate_sync_epoch
   new_epoch = await rotate_sync_epoch(engine)

   # MongoDB
   from sync_sdk.adapters.mongodb import rotate_mongodb_epoch
   new_epoch = await rotate_mongodb_epoch(database, metadata_prefix="sync_")
   ```

   Both generate a random epoch unless you pass `epoch="…"` (1–64 letters,
   digits, `.`, `_`, `:`, or `-`; it must differ from the current one).
   Record the value in your incident notes.
5. Start the services again.

Rotation must happen before the database serves anyone. Initialization never
changes an existing epoch, so redeploying or restarting is always safe.

## In the client

```python
from sync_sdk import RecoveryRequired

try:
    await sdk.sync_once()
except RecoveryRequired as error:
    state = store.recovery_state        # persisted: reason, epochs, cursor, detected_at
    show_sync_paused(state.reason)      # your UI; do not delete the local database
```

After detection:

- The reason is persisted in the local database. Every later `sync_once()`,
  in this process or after a restart, raises the same error without network
  I/O, and `run()` stops.
- Pending and quarantined mutations, local records, the cursor, and the saved
  epoch are left exactly as they were. The cursor is never reset to zero:
  replaying the restored feed over the old records would leave records that
  the restored database no longer has.
- `enqueue()` keeps working, so the application can keep accepting writes
  offline.
- A batch refused by the gateway had already been recorded as dispatched, so
  its mutations cannot be cancelled. The SDK assumes a dispatched mutation may
  have committed; here the gateway refused before writing.
- Diagnostics maps the error to the `history-diverged` playbook.

## Guarantees

| Scenario | Result |
| --- | --- |
| Normal server restart | Sync continues. The epoch is stored in the database. |
| Restore, then epoch rotation | Detected (`epoch_changed`) on the client's next push or pull, before anything is written. |
| Restore without rotation, client cursor beyond the restored head | Detected (`cursor_ahead`) by the high-water check. |
| Restore without rotation, new writes have taken the head past the client's cursor | **Not detected.** The client misses the changes that reuse its sequence numbers and keeps stale records. Only rotation prevents this. |
| Older transport, store, or server | Reduced guarantees; see below. |

The high-water check is a fallback for a forgotten rotation, not a
replacement: it works only until new writes overtake the client's cursor.

## Compatibility

Every protocol addition is optional. Requests without `epoch` or `cursor`
behave as before, the new response fields are ignored by older clients, and
older servers ignore the new query parameters. The price of that
compatibility is that older components get weaker guarantees, as follows.

| Client side | Server side | Behavior |
| --- | --- | --- |
| `SyncClient` with `SQLiteStore` and `HTTPTransport` or `DirectTransport` | This version | Full detection on push and pull. |
| Custom transport without `supports_epochs` | This version | Pulls: the gateway still labels pages, the store still compares epochs, and the gateway still checks the cursor. Pushes carry no epoch or cursor, so a push can be applied to a restored database before the following pull detects the restore. |
| Custom `LocalStore` without `RecoveryTracking` | This version | No epoch is saved, so only the gateway's cursor check applies, and detections are not persisted. |
| Any client | Gateway store without `EpochAwareStore` | Pages carry no epoch or high-water mark: no detection. A client that already saved an epoch stops with `epoch_withdrawn`. |
| This client | 0.2.0 server | No detection. The client works as before and saves no epoch. |
| 0.2.0 client | This version | Pulls with a cursor beyond the high-water mark get HTTP 409, which stops a 0.2.0 client like any other 4xx. Epoch changes, and every push, go unchecked. |

A client upgraded from 0.2.0 adopts the epoch of the first page it pulls. A
restore that happened before that first pull can be detected only by the
high-water check.

To make a custom transport epoch-aware, set `supports_epochs = True` and
accept `push(mutations, *, epoch=None, cursor=None)` and
`pull(cursor, limit, *, epoch=None)`. A custom gateway store becomes
epoch-aware by implementing `feed_head()` (returning `FeedHead(epoch,
sequence)`) and exposing `epoch` and `high_water` on its transactions.

## Schema changes

| Database | Change |
| --- | --- |
| SQL | `sync_clock.epoch` and `sync_change_log.epoch`, both `VARCHAR(64) NULL`. Reference-app Alembic revision `3f6a9c2e8b71` adds them and gives the database its first epoch. `initialize_sync_metadata` adds missing columns to SDK tables and sets a missing epoch. |
| MongoDB | `epoch` on the clock document and on each change document. `initialize_mongodb_metadata` sets a missing epoch. The existing `lock_epoch` field is unrelated: it is a write-conflict counter. |

The gateway refuses to serve, and `health_check()` returns `False`, while the
database has no epoch. Changes committed before the upgrade keep a `NULL`
epoch, which keeps their event IDs unchanged (see [events](events.md)).

## Kafka events

`event_id` includes the epoch the change was committed under, so after a
rotation a new change that reuses a sequence number gets a new ID instead of
colliding with an event from the discarded history. Restored changes keep
their original epoch, and therefore the IDs they were published with. A relay
whose checkpoint no longer matches the feed stops with `RecoveryRequired`
instead of retrying. See [events](events.md#delivery-guarantees).

## Recovering a client

For an opted-in PostgreSQL gateway, call
`await client.recover(projection="your-projection")` after restoring the
database and rotating its epoch. Recovery stages a consistent snapshot,
validates it, and installs the new replica and checkpoint in one transaction.
Use `await client.reconcile_uncertain()` to check held transmissions against
authoritative mutation history. The [recovery guide](hybrid-recovery.md)
explains what remains held and how to inspect it.

Preserve the local SQLite file. Its pending mutations and saved results are
evidence for reconciliation, including acknowledged writes that the restored
server may have lost. With adapters that cannot provide snapshots, the host
must reconcile the affected device and retained writes before resetting its
local database.

## Limits

- The overtaken case above is undetectable without rotation.
- Epochs are not authenticated. They detect accidents, not a malicious client
  or server.
- `EventRelay` keeps its epoch in memory. A relay whose checkpoint is stored
  outside the gateway database, and that was not running during the restore,
  is protected by the high-water check only.
- The MongoDB adapter reads the feed with majority read concern and commits
  sync writes with majority write concern. The restore runbook still applies
  when an operator replaces the authoritative database.
