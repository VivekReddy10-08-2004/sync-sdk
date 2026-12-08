from contextlib import asynccontextmanager

import pytest

from sync_sdk import (
    ChangeBatch,
    EntityRegistry,
    FeedHead,
    RecoveryRequired,
    SyncGateway,
)


class ExpiredFeedStore:
    read = False

    async def feed_head(self):
        return FeedHead(epoch="epoch-1", sequence=20, minimum_cursor=10)

    async def get_changes(self, cursor, limit):
        self.read = True
        return ChangeBatch(cursor=cursor, has_more=False, changes=[])

    async def health_check(self):
        return True

    def transaction(self):
        raise AssertionError


async def test_push_checks_the_floor_reported_inside_the_write_transaction():
    class Transaction:
        epoch = "epoch-1"
        high_water = 20
        minimum_cursor = 10

    class WriteStore(ExpiredFeedStore):
        @asynccontextmanager
        async def transaction(self):
            yield Transaction()

    gateway = SyncGateway(WriteStore(), EntityRegistry([]))
    with pytest.raises(RecoveryRequired) as caught:
        await gateway.apply_mutations([], epoch="epoch-1", cursor=9)
    assert caught.value.reason == "history_expired"
    assert await gateway.apply_mutations([], epoch="epoch-1", cursor=10) == []


async def test_cursor_below_replay_floor_requires_recovery():
    store = ExpiredFeedStore()
    gateway = SyncGateway(store, EntityRegistry([]))
    with pytest.raises(RecoveryRequired) as caught:
        await gateway.get_changes(9)
    assert caught.value.reason == "history_expired"
    assert (caught.value.cursor, caught.value.high_water) == (9, 20)
    assert not store.read


async def test_floor_advanced_during_read_rejects_the_incremental_page():
    class Store(ExpiredFeedStore):
        async def feed_head(self):
            return FeedHead(
                epoch="epoch-1", sequence=20, minimum_cursor=10 if self.read else 0
            )

    gateway = SyncGateway(Store(), EntityRegistry([]))
    with pytest.raises(RecoveryRequired) as caught:
        await gateway.get_changes(9)
    assert caught.value.reason == "history_expired"


def test_history_expired_wire_round_trip():
    error = RecoveryRequired(
        "history_expired",
        client_epoch="epoch-1",
        server_epoch="epoch-1",
        cursor=9,
        high_water=20,
    )
    restored = RecoveryRequired.from_wire(error.to_wire())
    assert restored is not None and restored.to_wire() == error.to_wire()
