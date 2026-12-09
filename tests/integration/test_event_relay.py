import asyncio
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import Column, MetaData, String, Table, inspect
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from sync_sdk import Change, ChangeBatch, Mutation
from sync_sdk.adapters.kafka import KafkaPublisher
from sync_sdk.adapters.sqlalchemy import (
    SQLAlchemyRelayCheckpoints,
    rotate_sync_epoch,
)
from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig
from sync_sdk.events import (
    CheckpointRegression,
    EntityEvents,
    EventRelay,
    EventRules,
    InMemoryCheckpointStore,
    PublishFailed,
    RelayOwnershipLost,
    event_id,
)


def change(sequence, entity="tasks", operation="create", **payload):
    return Change(
        sequence=sequence,
        entity=entity,
        entity_id=str(sequence),
        operation=operation,
        payload=payload,
        version=1,
        created_at=datetime(2026, 12, 1, tzinfo=UTC),
    )


def mutation(entity_id, operation="create", **payload):
    return Mutation(
        mutation_id=uuid4(),
        client_id="device",
        entity="tasks",
        entity_id=entity_id,
        operation=operation,
        payload=payload,
        created_at=datetime.now(UTC),
    )


class RecordingPublisher:
    def __init__(self, fail_times=0):
        self.fail_times = fail_times
        self.published = []

    async def publish(self, events):
        if self.fail_times:
            self.fail_times -= 1
            raise ConnectionError("broker unavailable")
        self.published.extend(events)


class FakeProducer:
    def __init__(self):
        self.sent = []

    async def send_and_wait(self, topic, value=None, key=None, headers=None, **_):
        self.sent.append((topic, value, key, headers))


@pytest.fixture
async def gateway(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'gateway.db'}")
    table = Table(
        "tasks",
        MetaData(),
        Column("id", String(50), primary_key=True),
        Column("title", String(100), nullable=False),
        Column("owner_email", String(100), nullable=False),
    )
    config = SQLAlchemyConfig()
    config.register_table("tasks", table)
    await config.create_tables(engine)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield config.build(sessions), sessions
    finally:
        await engine.dispose()


RULES = EventRules(
    dataset="tenant-a",
    default_topic="sync.committed.v1",
    entities={"tasks": EntityEvents(payload_fields=frozenset({"title"}))},
)


def test_rules_publish_only_approved_entities_and_fields():
    topic, envelope = RULES.route(change(7, title="Write", owner_email="a@b.c"))
    assert topic == "sync.committed.v1"
    assert envelope.payload == {"title": "Write"}
    assert envelope.partition_key == "tasks:7"
    assert envelope.event_id == event_id("tenant-a", 7)
    assert envelope.schema_version == "sync.change.v1"
    assert RULES.route(change(8, entity="secrets", value=1)) is None
    _, deleted = RULES.route(change(9, operation="delete"))
    assert deleted.payload is None


def test_rules_reference_only_and_topic_override():
    rules = EventRules(
        dataset="d",
        default_topic="default",
        entities={"audit": EntityEvents(topic="audit.v1")},
        publish_unlisted=True,
    )
    topic, envelope = rules.route(change(1, entity="audit", detail="x"))
    assert (topic, envelope.payload) == ("audit.v1", None)
    topic, envelope = rules.route(change(2, entity="other", detail="x"))
    assert (topic, envelope.payload) == ("default", None)
    for bad in [
        {"dataset": "", "default_topic": "t"},
        {"dataset": "d", "default_topic": "t", "entities": {"x": EntityEvents("")}},
    ]:
        with pytest.raises(ValueError):
            EventRules(**bad)


def test_event_ids_are_deterministic_per_dataset():
    assert event_id("a", 1) == event_id("a", 1)
    assert event_id("a", 1) != event_id("b", 1)
    assert event_id("a", 1) != event_id("a", 2)


async def test_relay_publishes_committed_changes_in_order(gateway):
    sync_gateway, sessions = gateway
    await sync_gateway.apply_mutations(
        [mutation(str(i), title=f"t{i}", owner_email="x@y.z") for i in range(5)]
    )
    publisher = RecordingPublisher()
    checkpoints = SQLAlchemyRelayCheckpoints(sessions)
    relay = EventRelay(sync_gateway, publisher, checkpoints, RULES, batch_size=2)

    reports = [await relay.relay_once() for _ in range(4)]
    assert [r.published for r in reports] == [2, 2, 1, 0]
    assert [r.has_more for r in reports] == [True, True, False, False]
    sequences = [envelope.sequence for _, envelope in publisher.published]
    assert sequences == sorted(sequences) and len(sequences) == 5
    assert all("owner_email" not in (e.payload or {}) for _, e in publisher.published)
    assert await checkpoints.load("default") == sequences[-1]


async def test_concurrent_relay_acquisition_has_one_owner(gateway):
    _, sessions = gateway
    stores = [SQLAlchemyRelayCheckpoints(sessions) for _ in range(2)]
    leases = await asyncio.gather(
        *(
            store.acquire(
                "race", f"owner-{index}", partition_id="default", lease_seconds=1
            )
            for index, store in enumerate(stores)
        )
    )
    assert sum(lease is not None for lease in leases) == 1


async def test_relay_lease_takeover_fences_the_previous_owner(gateway, monkeypatch):
    _, sessions = gateway
    first = SQLAlchemyRelayCheckpoints(sessions)
    second = SQLAlchemyRelayCheckpoints(sessions)
    now = 100.0

    async def database_timestamp(_session):
        return now

    monkeypatch.setattr(
        "sync_sdk.adapters.sqlalchemy._database_timestamp", database_timestamp
    )
    lease = await first.acquire(
        "relay", "owner-a", partition_id="default", lease_seconds=1
    )
    assert lease is not None
    assert (
        await second.acquire(
            "relay", "owner-b", partition_id="default", lease_seconds=1
        )
        is None
    )
    await first.save_fenced(lease, 3)

    now += 1
    replacement = await second.acquire(
        "relay", "owner-b", partition_id="default", lease_seconds=1
    )
    assert replacement is not None
    assert replacement.fencing_token == lease.fencing_token + 1
    with pytest.raises(RelayOwnershipLost):
        await first.save_fenced(lease, 4)
    await second.save_fenced(replacement, 4)
    assert await second.load("relay") == 4


async def test_database_epoch_rotation_invalidates_relay_authority(gateway):
    _, sessions = gateway
    first = SQLAlchemyRelayCheckpoints(sessions)
    lease = await first.acquire(
        "relay", "owner-a", partition_id="default", lease_seconds=60
    )
    assert lease is not None
    await rotate_sync_epoch(sessions.kw["bind"])

    replacement = await first.acquire(
        "relay", "owner-b", partition_id="default", lease_seconds=60
    )
    assert replacement is not None
    assert replacement.database_epoch != lease.database_epoch
    assert replacement.fencing_token == lease.fencing_token + 1
    with pytest.raises(RelayOwnershipLost):
        await first.validate(lease)


async def test_second_relay_stays_standby(gateway):
    sync_gateway, sessions = gateway
    await sync_gateway.apply_mutations([mutation("1", title="t", owner_email="e")])
    first_publisher = RecordingPublisher()
    second_publisher = RecordingPublisher()
    first = EventRelay(
        sync_gateway,
        first_publisher,
        SQLAlchemyRelayCheckpoints(sessions),
        RULES,
        owner_id="owner-a",
    )
    second = EventRelay(
        sync_gateway,
        second_publisher,
        SQLAlchemyRelayCheckpoints(sessions),
        RULES,
        owner_id="owner-b",
    )

    assert (await first.relay_once()).published == 1
    report = await second.relay_once()
    assert report.standby is True
    assert not second_publisher.published


async def test_relay_renews_while_broker_acknowledgment_is_slow(gateway):
    sync_gateway, sessions = gateway
    await sync_gateway.apply_mutations([mutation("1", title="t", owner_email="e")])
    started = asyncio.Event()
    finish = asyncio.Event()

    class SlowPublisher:
        async def publish(self, events):
            started.set()
            await finish.wait()

    relay = EventRelay(
        sync_gateway,
        SlowPublisher(),
        SQLAlchemyRelayCheckpoints(sessions),
        RULES,
        owner_id="owner-a",
        lease_seconds=0.6,
    )
    worker = asyncio.create_task(relay.relay_once())
    await asyncio.wait_for(started.wait(), timeout=2)
    # Longer than one lease: only renewal keeps ownership. Margins tolerate CI load.
    await asyncio.sleep(1.0)
    contender = SQLAlchemyRelayCheckpoints(sessions)
    assert (
        await contender.acquire(
            "default", "owner-b", partition_id="default", lease_seconds=1
        )
        is None
    )
    finish.set()
    assert (await worker).published == 1


async def test_broker_outage_keeps_checkpoint_and_republishes(gateway):
    sync_gateway, sessions = gateway
    await sync_gateway.apply_mutations([mutation("1", title="t", owner_email="e")])
    publisher = RecordingPublisher(fail_times=1)
    checkpoints = SQLAlchemyRelayCheckpoints(sessions)
    relay = EventRelay(sync_gateway, publisher, checkpoints, RULES)

    with pytest.raises(ConnectionError):
        await relay.relay_once()
    assert await checkpoints.load("default") == 0
    # Sync is unaffected while the broker is down.
    assert (await sync_gateway.get_changes(0)).changes
    report = await relay.relay_once()
    assert report.published == 1
    assert await checkpoints.load("default") == 1


async def test_checkpoint_failure_republishes_with_the_same_event_identity(gateway):
    sync_gateway, _ = gateway
    await sync_gateway.apply_mutations([mutation("1", title="t", owner_email="e")])
    publisher = RecordingPublisher()

    class FailingCheckpoint(InMemoryCheckpointStore):
        async def save(self, relay, cursor):
            if not getattr(self, "failed", False):
                self.failed = True
                raise ConnectionError("checkpoint unavailable")
            await super().save(relay, cursor)

    checkpoints = FailingCheckpoint()
    relay = EventRelay(sync_gateway, publisher, checkpoints, RULES)
    with pytest.raises(ConnectionError, match="checkpoint"):
        await relay.relay_once()
    assert await checkpoints.load("default") == 0

    await relay.relay_once()
    identities = [envelope.event_id for _, envelope in publisher.published]
    assert identities[0] == identities[1]
    assert await checkpoints.load("default") == 1


async def test_skipped_entities_still_advance_the_checkpoint():
    class Source:
        async def get_changes(self, cursor, limit):
            changes = [change(1, entity="private"), change(2, entity="private")]
            return ChangeBatch(cursor=2, has_more=False, changes=changes)

    checkpoints = InMemoryCheckpointStore()
    publisher = RecordingPublisher(fail_times=99)  # Never called.
    report = await EventRelay(Source(), publisher, checkpoints, RULES).relay_once()
    assert (report.published, report.skipped, report.cursor) == (0, 2, 2)
    assert await checkpoints.load("default") == 2


async def test_run_retries_after_failures_until_cancelled(gateway):
    sync_gateway, sessions = gateway
    await sync_gateway.apply_mutations([mutation("1", title="t", owner_email="e")])
    publisher = RecordingPublisher(fail_times=2)
    relay = EventRelay(
        sync_gateway, publisher, SQLAlchemyRelayCheckpoints(sessions), RULES
    )
    worker = asyncio.create_task(
        relay.run(interval=0.01, backoff_base=0.01, backoff_cap=0.02)
    )
    try:
        async with asyncio.timeout(5):
            while not publisher.published:
                await asyncio.sleep(0.01)
    finally:
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker
    assert len(publisher.published) == 1
    with pytest.raises(ValueError, match="timing"):
        await relay.run(interval=0)


@pytest.mark.parametrize("store_kind", ["memory", "sql"])
async def test_checkpoints_refuse_to_move_backwards(gateway, store_kind):
    _, sessions = gateway
    store = (
        InMemoryCheckpointStore()
        if store_kind == "memory"
        else SQLAlchemyRelayCheckpoints(sessions)
    )
    assert await store.load("r") == 0
    await store.save("r", 5)
    await store.save("r", 5)
    await store.save("r", 9)
    with pytest.raises(CheckpointRegression):
        await store.save("r", 3)
    assert await store.load("r") == 9
    assert await store.load("other") == 0


async def test_kafka_publisher_sends_keyed_json_in_order():
    producer = FakeProducer()
    events = [RULES.route(change(i, title=f"t{i}")) for i in (1, 2)]
    await KafkaPublisher(producer).publish(events)
    assert [topic for topic, *_ in producer.sent] == ["sync.committed.v1"] * 2
    _, value, key, headers = producer.sent[0]
    assert key == b"tasks:1"
    assert json.loads(value)["payload"] == {"title": "t1"}
    assert dict(headers)["event_id"] == str(event_id("tenant-a", 1)).encode()
    assert dict(headers)["schema_version"] == b"sync.change.v1"


async def test_migration_creates_and_drops_relay_checkpoints(tmp_path):
    path = tmp_path / "migrated.db"
    env = {**os.environ, "SYNC_DATABASE_URL": f"sqlite+aiosqlite:///{path}"}

    def alembic(*args):
        subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            env=env,
            check=True,
            capture_output=True,
            timeout=30,
        )

    async def tables():
        engine = create_async_engine(env["SYNC_DATABASE_URL"])
        try:
            async with engine.connect() as connection:
                return await connection.run_sync(
                    lambda c: set(inspect(c).get_table_names())
                )
        finally:
            await engine.dispose()

    await asyncio.to_thread(alembic, "upgrade", "head")
    names = await tables()
    assert "sync_relay_checkpoints" in names
    assert "sync_relay_leases" in names
    await asyncio.to_thread(alembic, "downgrade", "6f0d71d96d1a")
    names = await tables()
    assert "sync_relay_checkpoints" not in names
    assert "sync_relay_leases" not in names


async def test_partial_publish_keeps_acknowledged_progress(gateway):
    sync_gateway, sessions = gateway
    await sync_gateway.apply_mutations(
        [mutation(str(i), title="t", owner_email="e") for i in range(5)]
    )

    class FailsOnThirdSend(FakeProducer):
        async def send_and_wait(self, topic, value=None, key=None, headers=None, **_):
            if len(self.sent) == 2 and not getattr(self, "failed", False):
                self.failed = True
                raise ConnectionError("broker dropped")
            await super().send_and_wait(topic, value, key, headers)

    producer = FailsOnThirdSend()
    checkpoints = SQLAlchemyRelayCheckpoints(sessions)
    relay = EventRelay(sync_gateway, KafkaPublisher(producer), checkpoints, RULES)
    with pytest.raises(PublishFailed) as error:
        await relay.relay_once()
    assert error.value.acknowledged == 2
    assert await checkpoints.load("default") == 2  # Sequences 1 and 2 are kept.
    report = await relay.relay_once()
    assert report.published == 3
    keys = [key for _, _, key, _ in producer.sent]
    assert len(keys) == len(set(keys)) == 5, "acknowledged events were resent"


def test_publish_failed_rejects_negative_counts():
    with pytest.raises(ValueError):
        PublishFailed(-1)


async def test_live_kafka_relay_replays_only_unconfirmed_events(gateway):
    broker = os.getenv("SYNC_TEST_KAFKA_URL")
    if not broker:
        pytest.skip("SYNC_TEST_KAFKA_URL is not configured")
    from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    sync_gateway, sessions = gateway
    topic_name = f"sync-sdk-test-{uuid4().hex}"
    rules = EventRules(
        dataset="kafka-test",
        default_topic=topic_name,
        entities={"tasks": EntityEvents(payload_fields=frozenset({"title"}))},
    )
    await sync_gateway.apply_mutations(
        [
            mutation(
                "one",
                "create" if i == 0 else "update",
                title=f"value-{i}",
                owner_email="private@example.test",
            )
            for i in range(3)
        ]
    )

    class LoseSecondAcknowledgement:
        def __init__(self, producer):
            self.producer = producer
            self.sent = 0

        async def send_and_wait(self, *args, **kwargs):
            result = await self.producer.send_and_wait(*args, **kwargs)
            self.sent += 1
            if self.sent == 2:
                raise TimeoutError("The relay did not receive the acknowledged result")
            return result

    admin = AIOKafkaAdminClient(bootstrap_servers=broker, request_timeout_ms=5000)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(topic_name, num_partitions=1, replication_factor=1)]
        )
        checkpoints = SQLAlchemyRelayCheckpoints(sessions)
        async with AIOKafkaProducer(
            bootstrap_servers=broker, acks="all", request_timeout_ms=5000
        ) as producer:
            first = EventRelay(
                sync_gateway,
                KafkaPublisher(LoseSecondAcknowledgement(producer)),
                checkpoints,
                rules,
            )
            with pytest.raises(PublishFailed):
                await first.relay_once()
            assert await checkpoints.load("default") == 1

        async with AIOKafkaProducer(
            bootstrap_servers=broker, acks="all", request_timeout_ms=5000
        ) as producer:
            restarted = EventRelay(
                sync_gateway,
                KafkaPublisher(producer),
                SQLAlchemyRelayCheckpoints(sessions),
                rules,
            )
            assert (await restarted.relay_once()).standby
            await first.close()
            assert (await restarted.relay_once()).published == 2
            assert await checkpoints.load("default") == 3
            await restarted.close()

        async with AIOKafkaConsumer(
            topic_name,
            bootstrap_servers=broker,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            request_timeout_ms=5000,
        ) as consumer:
            async with asyncio.timeout(15):
                records = [await consumer.getone() for _ in range(4)]
        events = [json.loads(record.value) for record in records]
        assert [event["sequence"] for event in events] == [1, 2, 2, 3]
        assert events[1]["event_id"] == events[2]["event_id"]
        assert len({event["event_id"] for event in events}) == 3
        assert [event["payload"] for event in events] == [
            {"title": f"value-{index}"} for index in (0, 1, 1, 2)
        ]
    finally:
        await admin.delete_topics([topic_name])
        await admin.close()
