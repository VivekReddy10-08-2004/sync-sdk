# restore-epochs: Detect divergence after a database restore

**Branch:** `restore-epochs` · **Base:** `partitioning` · **Roadmap phase:** Restore safety, milestone 1 (detection)

## Summary

Restoring a gateway database from a backup rewound its change log, and
clients whose cursor was past the restore point silently diverged: they
received an empty page, raised no error, missed every change that later
reused their sequence numbers, and kept records the server no longer had.
The reliability review reproduced this.

This branch makes that divergence detectable. Every gateway database gets a
persistent **epoch**, replaced only by an explicit rotation after a restore.
Clients send their saved epoch and cursor on every push and pull, and the
gateway refuses requests from a different history. A **high-water check** (a
cursor beyond the latest committed change) catches a forgotten rotation for
as long as the client's cursor stays ahead of the restored head. On
divergence the client stops with a typed, persisted `RecoveryRequired` and
keeps all local state.

Automatic recovery (milestone 2) is not part of this branch. Its proposed
automatic/manual boundary and issue backlog are documented in
[hybrid recovery](../hybrid-recovery.md).

User documentation: [restores](../restores.md).

## What changed

| Area | Files | Change |
| --- | --- | --- |
| Wire models | `models.py` | `ChangeBatch.epoch`, `ChangeBatch.high_water`, `Change.epoch`, all optional. `validate_epoch()` and `new_epoch()`. |
| Contracts | `ports.py` | `RecoveryRequired` (reasons `epoch_changed`, `cursor_ahead`, `epoch_withdrawn`; wire form for HTTP 409), `RecoveryState`, `FeedHead`, `page_divergence()`, `supports_epochs()`, and the optional `EpochAwareStore` and `RecoveryTracking` protocols. |
| Gateway | `gateway.py` | `apply_mutations(…, epoch=, cursor=)` checks under the write lock before applying anything. `get_changes(…, epoch=)` checks against the feed head and labels the page. |
| SQL adapter | `adapters/sqlalchemy.py` | `sync_clock.epoch` and `sync_change_log.epoch` columns; `rotate_sync_epoch()`; `SQLAlchemyStore.feed_head()`; transactions expose `epoch` and `high_water`; captured changes carry the epoch. `initialize_sync_metadata()` adds missing columns and sets a missing epoch; `health_check()` requires an epoch. |
| MongoDB adapter | `adapters/mongodb.py` | Same, on the clock document and change documents; `rotate_mongodb_epoch()`. |
| HTTP | `integrations/fastapi.py`, `adapters/http.py` | Optional `epoch` and `cursor` query parameters; `RecoveryRequired` sent as HTTP 409 with `detail.code = "sync.recovery_required"` and mapped back by the transport. |
| In-process | `adapters/direct.py` | Passes epochs through when the gateway supports them. |
| Client | `client.py`, `store.py` | `SQLiteStore.epoch`, `recovery_state`, and `require_recovery()`; `apply_page` validates and saves the epoch atomically with records and cursor. `SyncClient` sends epoch and cursor, persists detections, and refuses to sync, without I/O, while a recovery state exists. |
| Events | `events/envelope.py`, `events/relay.py` | `event_id(dataset, sequence, epoch)`; `EventEnvelope.epoch`. The relay tracks the epoch and `run()` stops on `RecoveryRequired`. |
| Diagnostics | `diagnostics/playbooks.py` | `history-diverged` playbook; `metadata-not-initialized` also matches a missing `epoch` column. |
| Migration | `migrations/versions/3f6a9c2e8b71_add_database_epochs.py` | Adds both columns and gives an existing database its first epoch. |
| Docs | `docs/restores.md` (new), `contracts.md`, `events.md`, `diagnostics.md` | Restore runbook, guarantees, compatibility matrix, failure class F11. |

## Design decisions

**The epoch lives in the clock row or document.** The push check reads it
under the lock every write already takes, so the check and the batch are
atomic, and a rotation is serialized against in-flight batches.

**Rotation is explicit; initialization never rotates.** Restarts, redeploys,
and repeated `initialize_sync_metadata` calls keep the epoch. Only
`rotate_sync_epoch` or `rotate_mongodb_epoch` replaces it, as a step in the
restore runbook.

**Both push and pull are checked.** Checking pulls alone would let a client
commit writes based on obsolete state before its next pull revealed the
restore.

**The pull check reads the head after the page.** The head only moves
forward, so it covers every change in the page and gives the page the epoch
current at the end of the read.

**Detections are persisted and never automatically cleared.** The first
detection is kept, and every later `sync_once()` raises it without I/O, also
after a restart. Nothing is reset: not the cursor (replaying the restored feed
over old records would leave stale ones), not pending mutations (their
outcomes may need reconciling), not records, not the epoch. `enqueue()` still
works.

**Each change records the epoch it was committed under.** Event IDs derive
from it. Restored changes keep their original epoch, and so the IDs they were
published with. New changes at reused sequence numbers get new IDs.
Changes committed before this branch keep a `NULL` epoch and their original
`dataset:sequence` IDs, so upgrading republishes nothing under a new ID.

**Compatibility by optional fields and capability flags.** New query
parameters are ignored by older servers, new response fields are ignored by
older clients, and components that do not declare `supports_epochs` are
called exactly as before. Older components get weaker guarantees, listed in
[restores](../restores.md#compatibility), rather than errors.

**Fail closed when verification is lost.** A client that has an epoch stops
(`epoch_withdrawn`) if pages stop carrying one, and a gateway refuses an epoch
it cannot verify. A database without an epoch is not served.

**Epochs are opaque labels** of 1 to 64 safe characters. Rotation generates a
random UUID hex by default; operators may pass a readable label.

## Not implemented

- Milestone 2, divergence recovery: consistent snapshot download, local
  replica reconciliation, revalidation of pending and post-restore mutations,
  and controlled resumption. A stopped client currently needs a manual
  decision; [hybrid recovery](../hybrid-recovery.md) defines the planned safety
  boundary and backlog.
- A command-line tool for rotation. The runbook calls the Python functions.
- Persisting the relay's epoch with its checkpoint. A relay checkpoint stored
  outside the gateway database is protected by the high-water check only.
- Majority read concern for MongoDB feed reads (a separate finding from the
  reliability review).
- No CHANGELOG entry, consistent with the other roadmap branches.

## Verification

```bash
uv sync --locked --group dev --all-extras
uv run pytest -q                                   # 206 passed, 5 skipped
uv run ruff check src tests benchmarks             # passed
MYPYPATH=src uv run mypy src benchmarks/sync_throughput.py   # passed
SYNC_DATABASE_URL=sqlite+aiosqlite:///<tmp>/m.db uv run alembic upgrade head   # passed
```

`tests/integration/test_restore_epochs.py` (28 tests) restores real database
files: a file-backed SQLite gateway is stopped, its file copied back from a
backup, and restarted. It covers:

| Scenario | Expected | Result |
| --- | --- | --- |
| Normal restart (twice) | Sync continues; epoch unchanged | Passed |
| Restore with rotation, pull | `epoch_changed`; cursor, epoch, records unchanged | Passed |
| Restore with rotation, push | `epoch_changed`; nothing written on the server; mutation still pending | Passed |
| Restore without rotation, cursor ahead (pull and push) | `cursor_ahead`; nothing written | Passed |
| Restore without rotation, head overtakes cursor | Not detected (documented limitation, pinned by a test) | Passed |
| Older transport without epochs | Pulls still checked; a push reaches the restored database before detection | Passed |
| New client against a server without epochs | Works; saves no epoch; no new parameters break the old server | Passed |
| Old client against this server | Responses still parse with the 0.2.0 model; a cursor ahead gets HTTP 409 | Passed |

It also covers: detection over real HTTP (ASGI) on push and pull; the
recovery state surviving a process restart and blocking all network I/O while
`enqueue()` still works; a simulated disk error while saving the epoch,
leaving epoch, cursor, and records all unsaved; `epoch_withdrawn` on both
the client and the gateway; an unrelated HTTP 409 not being mistaken for
recovery; the wire round trip; rotation rules and persistence; upgrading SDK
tables created before epochs; refusing to serve without an epoch; captured
outside writes carrying the epoch; event IDs (legacy IDs unchanged, restored
changes keep their IDs, reused sequences get new IDs); and the relay stopping
on `cursor_ahead` and on a rotation while running.

The reproduction from the reliability review (a reader at cursor 6, the
database restored to head 3, two new writes) previously returned an empty
page with no error. It now raises `RecoveryRequired(reason="cursor_ahead")`.

The Alembic revision was run on a SQLite database holding a 0.2.0-era clock
row and change: upgrade set an epoch and left the old change's epoch `NULL`;
downgrade and upgrade again succeeded. `alembic check` reports only the
pre-existing `BIGINT` to `Integer` difference on `change_log.sequence`, noted
on the baseline.

Not verified locally: the MongoDB adapter. Its live test
(`test_mongodb_epochs_persist_rotate_and_label_changes`) runs in the Database
adapters workflow. PostgreSQL and MySQL were not run live; the new columns
compile for both dialects (`test_metadata_compiles_for_sql_dialects`), and the
diagnostics patterns for their error messages are unit-tested.

## Merge notes

- Merges after `partitioning`. It changes shared core files (`gateway.py`,
  `client.py`, `store.py`, `ports.py`, `models.py`, both database adapters,
  the FastAPI router, and the HTTP transport), so any branch started from an
  earlier base needs a rebase.
- Alembic: `3f6a9c2e8b71` revises `9b3e7d4a2c15`. Any later revision must
  revise `3f6a9c2e8b71`.
- Wire protocol: additive only. Deployments may upgrade gateways and clients
  in either order; see [restores](../restores.md#compatibility) for the
  guarantees of each mix.
- Operations: after merging, every restore runbook must include the epoch
  rotation step.
