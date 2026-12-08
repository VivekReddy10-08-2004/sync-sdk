# Event streaming

[Return to the docs index](README.md#deploy-and-operate) · [Relay operations](operations.md#partition-relay-supervisor) · [Live relay tests](../TESTING.md#live-integrations)

The event relay publishes committed changes to a broker you operate, such as
Kafka, for consumers like analytics or evaluation services. It is optional:
sync works the same with or without it, and a broker outage never affects
devices.

## How it works

```text
gateway transaction ──► change log (committed) ──► EventRelay ──► your broker ──► consumers
                         sync_change_log             checkpoint
```

1. The gateway writes business data, versions, results, and the change-log
   entry in one transaction. The change log is the publication outbox, so
   there is no database-and-broker dual write.
2. `EventRelay` reads committed changes after its checkpoint, in sequence
   order, through the same `get_changes()` contract devices use.
3. `EventRules` decides which changes become events, on which topic, and
   which payload fields are included.
4. The publisher sends the page and waits for the broker to acknowledge every
   event. Then the checkpoint is saved. If a send fails partway, the
   publisher raises `PublishFailed` with the number of acknowledged events,
   and the checkpoint moves past those events only.

Kafka sits downstream of committed state. It is not part of the device queue,
the gateway transaction, or the device acknowledgement: a device's mutation is
acknowledged when the gateway commits, whether or not the event has been
published yet.

## Set it up

```python
import os

from aiokafka import AIOKafkaProducer   # your choice of client; not an SDK dependency
from aiokafka.helpers import create_ssl_context
from sync_sdk.adapters.kafka import KafkaPublisher
from sync_sdk.adapters.sqlalchemy import SQLAlchemyRelayCheckpoints
from sync_sdk.events import EntityEvents, EventRelay, EventRules

rules = EventRules(
    dataset="tenant-a",
    default_topic="sync.committed.v1",
    entities={
        "tasks": EntityEvents(payload_fields=frozenset({"title", "done"})),
        "audit": EntityEvents(topic="sync.audit.v1"),   # reference only
    },
)

producer = AIOKafkaProducer(
    bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    security_protocol="SSL",
    ssl_context=create_ssl_context(cafile=os.environ["KAFKA_CA_FILE"]),
    acks="all",
    enable_idempotence=True,
)
await producer.start()
try:
    relay = EventRelay(
        gateway,                                  # SyncGateway or any GatewayStore
        KafkaPublisher(producer),
        SQLAlchemyRelayCheckpoints(session_factory),
        rules,
        name="kafka-main",
    )
    await relay.run(interval=1.0)
finally:
    await producer.stop()
```

For MongoDB gateways, use
`MongoDBRelayCheckpoints(database, metadata_prefix=...)` with the same prefix
as the gateway.

You own the broker: provisioning, topics, credentials, TLS, retention,
capacity, and cost. Load credentials from your secret store; the SDK never
reads or stores them.

## Event envelope

Events are JSON with schema version `sync.change.v1`:

```json
{
  "event_id": "2f6c…",
  "schema_version": "sync.change.v1",
  "dataset": "tenant-a",
  "partition_key": "tasks:42",
  "entity": "tasks",
  "entity_id": "42",
  "operation": "update",
  "version": 3,
  "sequence": 1081,
  "committed_at": "2026-12-01T12:00:00Z",
  "payload": {"title": "Ship it", "done": true},
  "epoch": "9f2c41d07a8e4b1c9a37c0e2d5f6b8a1"
}
```

| Field | Meaning |
| --- | --- |
| `event_id` | UUIDv5 of `dataset`, `epoch`, and `sequence`; of `dataset` and `sequence` alone for changes committed before epochs. In tenant-partitioned mode the sync partition ID is included too, because every partition numbers its changes from 1. Republishing a change gives the same ID. |
| `partition_key` | `entity:entity_id`; in tenant-partitioned mode `partition_id:entity:entity_id`. `KafkaPublisher` uses it as the message key. |
| `partition_id` | The sync partition (tenant feed) the change belongs to; `null` in single-partition mode. Unrelated to Kafka topic partitions, which Kafka chooses from the message key. |
| `sequence` | Position in the gateway's change log. Unique within one `epoch`. |
| `payload` | Only fields listed in `payload_fields`; `null` for deletes and reference-only rules. |
| `epoch` | [Database epoch](restores.md) the change was committed under; `null` for changes committed before epochs. Added without a schema version change: consumers that ignore unknown fields are unaffected. |

`KafkaPublisher` also sets the headers `event_id` and `schema_version`.

## Publication rules

- Only entities listed in `EventRules.entities` are published. With
  `publish_unlisted=True`, other entities are published as references with no
  payload.
- A payload field is published only if it is listed. Leave secrets and
  personal data out of `payload_fields`.
- Skipped changes still advance the checkpoint.
- Use a distinct `dataset` per gateway database: event IDs are unique only
  within one.

## Delivery guarantees

| Guarantee | Detail |
| --- | --- |
| At least once | Events the broker accepted but the relay did not record are sent again: for example after a crash before the checkpoint is saved, or a send that timed out after the broker stored it. Consumers must deduplicate by `event_id`. |
| Partial progress | A publisher that raises `PublishFailed(acknowledged=n)` keeps the first `n` events' progress, so a flaky broker does not cause whole pages to be resent. `KafkaPublisher` does this; a custom publisher that raises any other exception gets whole-page retries. |
| Order per record | Changes to one `entity:entity_id` are published in commit order with the same key. `KafkaPublisher` waits for each acknowledgement before the next send. There is no global order across keys. |
| No loss on outage | While the broker is down, the checkpoint does not move and the change log keeps every change. `run()` retries with exponential backoff (`backoff_base` to `backoff_cap`). |
| Monotonic progress | Checkpoint stores refuse to move backwards (`CheckpointRegression`). |
| One relay per name | SQL and MongoDB checkpoint stores acquire a renewable database lease per relay and partition. A second instance remains in standby, and a fencing token prevents an expired owner from advancing the checkpoint. In-memory and custom legacy stores remain process-local. |
| Restores | A restored database reuses sequence numbers, so `event_id` includes the epoch the change was committed under. After an [epoch rotation](restores.md), new changes get new IDs instead of colliding with events from the discarded history, and restored changes keep the IDs they were published with. `run()` stops with `RecoveryRequired` instead of retrying when the feed's history no longer matches the relay's checkpoint. |

There is no end-to-end exactly-once effect. A consumer that causes external
side effects should record processed `event_id`s in the same transaction as
its own state change.

## Schema

SQL gateways need the `sync_relay_checkpoints` and `sync_relay_leases`
tables. `initialize_sync_metadata` and `SQLAlchemyConfig.create_tables`
create them; Alembic revisions `9b3e7d4a2c15` and `d2b8a6f4c901` migrate
existing databases (`5e9c3b7a1d24` adds the tenant-partition tables). MongoDB gateways use the matching
`<prefix>relay_checkpoints` and `<prefix>relay_leases` collections.
Lease expiry uses database time. Ownership is renewed while broker
acknowledgments are in flight.

In tenant-partitioned mode, run one relay per partition: pass
`gateway.partition_feed(partition_id)` as the source and the same
`partition_id` to `EventRelay`. Each partition gets its own checkpoint and
lease, so relays for different tenants run in parallel.

## Telemetry

| Metric | Type |
| --- | --- |
| `sync.relay.events.published` | Counter |
| `sync.relay.events.skipped` | Counter |
| `sync.relay.failures` | Counter |
| `sync.relay.cursor` | Gauge |
| `sync.relay.page.duration` | Histogram (ms) |

Each carries `sync.relay.name`. Publishing runs in a `sync.relay.publish` span.
Alert when `sync.relay.failures` rises or `sync.relay.cursor` stops advancing
while the gateway keeps committing.

## Limits

- Inbound writes do not go through Kafka; only committed changes go out.
- Database fencing protects checkpoint progression but cannot revoke messages
  already sent by an expired publisher. Delivery remains at least once, so
  consumers must deduplicate stable event IDs.
- The relay polls. Latency is about `interval` when idle.
- Events are sent one at a time for strict per-key order, which limits
  throughput. Batching with an idempotent producer is a possible later change.
- The change log is never pruned, so a stopped relay can always catch up.
  Pruning the log in the future must respect every relay's checkpoint.
- The relay remembers the epoch in memory only. Keep its checkpoints in the
  gateway database (`SQLAlchemyRelayCheckpoints`, `MongoDBRelayCheckpoints`)
  so that a restore rewinds them with the change log. A checkpoint kept
  elsewhere is checked against the high-water mark only; see
  [restores](restores.md#limits).
- A database restored without an epoch rotation reuses sequences, and
  therefore event IDs, for different changes. Always rotate after a restore.
