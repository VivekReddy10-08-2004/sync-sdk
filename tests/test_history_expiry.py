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


async def test_cursor_below_replay_floor_requires_recovery():
    store = ExpiredFeedStore()
    gateway = SyncGateway(store, EntityRegistry([]))
    with pytest.raises(RecoveryRequired) as caught:
        await gateway.get_changes(9)
    assert caught.value.reason == "history_expired"
    assert (caught.value.cursor, caught.value.high_water) == (9, 20)
    assert not store.read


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
