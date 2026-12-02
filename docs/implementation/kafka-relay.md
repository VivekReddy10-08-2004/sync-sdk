# kafka-relay: Post-commit event relay with a Kafka publisher

**Branch:** `kafka-relay` · **Base:** `diagnostics-mvp` · **Roadmap phase:** 5

## Summary

Committed changes can now be published to a developer-operated broker. A new
`sync_sdk.events` package defines a versioned event envelope, publication
rules, and an `EventRelay` that reads the gateway's committed change log and
saves its progress only after the broker acknowledges a page. A
`KafkaPublisher` adapter works with any aiokafka-compatible producer, and
durable checkpoint stores exist for SQL and MongoDB gateways. Sync behavior is
unchanged.

The user guide is [`docs/events.md`](../events.md).

## What changed

| File | Change |
| --- | --- |
| `src/sync_sdk/events/envelope.py` | `EventEnvelope` (`sync.change.v1`), deterministic `event_id()`, and `EventRules` / `EntityEvents` for entity, topic, and payload-field allowlists. |
| `src/sync_sdk/events/ports.py` | `ChangeSource`, `EventPublisher`, `RelayCheckpointStore` protocols; `PublishFailed`, `CheckpointRegression`. |
| `src/sync_sdk/events/relay.py` | `EventRelay` (`relay_once()`, `run()` with backoff), `RelayReport`, `InMemoryCheckpointStore`. |
| `src/sync_sdk/adapters/kafka.py` | `KafkaPublisher`: keyed JSON, `event_id` and `schema_version` headers, one acknowledged send at a time. |
| `src/sync_sdk/adapters/sqlalchemy.py` | `sync_relay_checkpoints` table in `sync_metadata`; `SQLAlchemyRelayCheckpoints`. |
| `src/sync_sdk/adapters/mongodb.py` | `relay_checkpoints` metadata collection; `MongoDBRelayCheckpoints`. |
| `migrations/versions/9b3e7d4a2c15_add_relay_checkpoints.py` | Alembic revision for the reference app. |
| `docs/events.md` | User guide. |
| `tests/integration/test_event_relay.py` | 13 tests. |
| `tests/integration/test_mongodb_adapter.py` | One live MongoDB checkpoint test, run by the database workflow. |

## Design decisions

**The change log is the publication outbox.** The design asks for a durable
publication outbox "or suitably retained committed change log". Every adapter
already writes `sync_change_log` in the same transaction as business data, in
commit order, and never prunes it. Reusing it gives atomic publication intent
with no gateway or adapter write-path changes, and no dual write.

**Progress is a separate, monotonic checkpoint.** It is saved after the
publisher returns, or, when the publisher raises `PublishFailed`, up to the
last acknowledged event. A crash or broker failure therefore republishes
rather than skips, and a flaky broker does not cause whole pages to be resent.
Checkpoint stores refuse to move backwards.

**Event IDs are derived, not stored.** `uuid5(dataset, sequence)` gives every
republished copy the same ID, which is what consumers deduplicate on.

**Payloads are allowlisted.** Nothing is published unless its entity is
listed, and no payload field is published unless it is listed. Deletes carry
no payload.

**No Kafka dependency.** The client library is an open decision in the design,
and adding one would change `uv.lock` and the CI matrix for every Python
version. `KafkaPublisher` accepts any producer with aiokafka's
`send_and_wait` signature; the developer owns its configuration and lifecycle.

**Strict per-key order over throughput.** Sending one event at a time and
waiting for each acknowledgement guarantees order per key even across retries.
Batching can come later, with an idempotent producer, if measurements show a
need.

## Not implemented

- A bundled Kafka client, a configuration loader for the design's
  `event_streaming` YAML block, or topic administration.
- Push-based (non-polling) relay and lag measured against the head of the log.
- Batched or concurrent sends.
- Change-log pruning with relay-aware retention.
- Validation against StackTrace.run.
- Partition-aware feeds; the relay reads the single global feed. `partitioning`
  will need a per-partition relay checkpoint when it changes the feed.

## Verification

```sh
uv run pytest -q                                   # 71 passed, 4 skipped
uv run ruff check src tests benchmarks             # passed
MYPYPATH=src uv run mypy src benchmarks/sync_throughput.py   # passed
SYNC_DATABASE_URL=sqlite+aiosqlite:///<tmp>/m.db uv run alembic upgrade head   # passed
```

Tests cover payload and entity allowlists, topic routing, deterministic event
IDs, in-order paged publication from a real SQLite gateway, a broker outage
that leaves the checkpoint in place and republishes, partial progress after
a failed send without resending acknowledged events, checkpoint advance past
skipped changes, the `run()` retry loop and cancellation, monotonic SQL and
in-memory checkpoints, Kafka message shape, and the Alembic upgrade and
downgrade.

Not verified locally: `MongoDBRelayCheckpoints` (no MongoDB here; its test runs
in the Database adapters workflow) and a real Kafka broker (the publisher was
tested with a fake producer).

### Scenario testing

A separate, uncommitted scenario run (13 cases, all passing after the fix
below) went beyond the unit tests:

- 10 random workloads of 60 gateway batches (creates, updates, deletes across
  16 records) committed while `run()` relayed concurrently, through a broker
  that failed 15% of sends: every committed change was delivered, none was
  invented, and per-key order held.
- A relay process killed with `os._exit` after the broker accepted a page but
  before the checkpoint was saved: the restarted relay resent exactly that
  page with the same event IDs.
- Rows inserted and updated outside the gateway, picked up by
  `SQLAlchemyChangeCapture`, were relayed as `create` and `update` events.
- Two relay names read the same log at different speeds with independent
  checkpoints.

The run found one problem, now fixed: the checkpoint advanced only after a
whole page succeeded, so each failed send resent every event already
acknowledged in that page. With 15% of sends failing, one run delivered 721
messages for 67 changes, and large pages risked never completing. Publishers
can now raise `PublishFailed(acknowledged=n)`, `KafkaPublisher` does, and the
relay keeps that progress. The same scenarios then delivered each change
exactly once. A regression test covers it.

`alembic check` reports one difference, a `BIGINT` to `Integer` type on the
reference app's `change_log.sequence`. It exists on the baseline too and is
unrelated to this branch; the new table matches its migration exactly.

## Merge notes

- `src/sync_sdk/adapters/sqlalchemy.py` and `mongodb.py`: the relay additions
  are rebased cleanly on the earlier queue and diagnostics work.
- Alembic: `9b3e7d4a2c15` revises `6f0d71d96d1a`. Any later revision on
  another branch must revise `9b3e7d4a2c15` once this merges.
- Add a CHANGELOG `[Unreleased]` entry when merging.
