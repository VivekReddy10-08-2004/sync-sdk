import base64
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from sync_sdk import Mutation
from sync_sdk.partitioning import (
    TOKEN_PREFIX,
    CrossPartitionBatch,
    FencingToken,
    InvalidCheckpoint,
    OwnershipMap,
    PartitionedCheckpoint,
    PartitionRouter,
    ResnapshotRequired,
    StaleOwner,
    stable_partition,
)


def token_for(body):
    raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
    return TOKEN_PREFIX + base64.urlsafe_b64encode(raw).decode().rstrip("=")


# Checkpoints


def test_checkpoint_round_trips_canonically():
    first = PartitionedCheckpoint(3, {"b": 9, "a": 4, "c": 0})
    second = PartitionedCheckpoint(3, {"a": 4, "b": 9})
    assert first == second
    assert first.encode() == second.encode()
    assert first.encode().startswith(TOKEN_PREFIX)
    assert PartitionedCheckpoint.decode(first.encode()) == first
    assert dict(first.offsets) == {"a": 4, "b": 9}
    assert first.offset("missing") == 0


def test_checkpoint_advances_only_forward_and_is_immutable():
    start = PartitionedCheckpoint(1)
    moved = start.advance("a", 5).advance("b", 2).advance("a", 5)
    assert dict(moved.offsets) == {"a": 5, "b": 2}
    assert dict(start.offsets) == {}
    with pytest.raises(InvalidCheckpoint, match="cannot move"):
        moved.advance("a", 4)
    with pytest.raises(TypeError):
        moved.offsets["a"] = 1  # type: ignore[index]


@pytest.mark.parametrize(
    "token",
    [
        "",
        "5",
        "p2.e30",
        TOKEN_PREFIX + "!!!",
        TOKEN_PREFIX + base64.urlsafe_b64encode(b"\xff\xfe").decode(),
        token_for([1, 2]),
        token_for({"v": 2, "layout": 1, "offsets": {}}),
        token_for({"v": 1, "layout": 1, "offsets": {}, "extra": 1}),
        token_for({"v": 1, "layout": -1, "offsets": {}}),
        token_for({"v": 1, "layout": True, "offsets": {}}),
        token_for({"v": 1, "layout": 1, "offsets": {"a": -1}}),
        token_for({"v": 1, "layout": 1, "offsets": {"a": 1.5}}),
        token_for({"v": 1, "layout": 1, "offsets": {"a": True}}),
        token_for({"v": 1, "layout": 1, "offsets": {"": 1}}),
        token_for({"v": 1, "layout": 1, "offsets": {"a": 0}}),  # Not canonical.
        token_for({"v": 1, "layout": 1, "offsets": []}),
    ],
)
def test_checkpoint_rejects_malformed_tokens(token):
    with pytest.raises(InvalidCheckpoint):
        PartitionedCheckpoint.decode(token)


def test_checkpoint_rejects_oversized_tokens():
    many = PartitionedCheckpoint(1, {f"p{i}": 1 for i in range(5)})
    with pytest.raises(InvalidCheckpoint, match="too many"):
        PartitionedCheckpoint.decode(many.encode(), max_partitions=4)
    with pytest.raises(InvalidCheckpoint, match="too large"):
        PartitionedCheckpoint.decode(TOKEN_PREFIX + "A" * 70_000)


def test_checkpoint_rejects_deeply_nested_json():
    depth = 20_000  # Within the size limit, beyond the JSON parser's recursion.
    token = token_for_raw(
        '{"v":1,"layout":1,"offsets":' + "[" * depth + "]" * depth + "}"
    )
    assert len(token) < 65_536
    with pytest.raises(InvalidCheckpoint):
        PartitionedCheckpoint.decode(token)


def token_for_raw(text):
    encoded = base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")
    return TOKEN_PREFIX + encoded


def test_checkpoint_layout_and_authorization_checks():
    checkpoint = PartitionedCheckpoint(2, {"tenant-a": 7})
    checkpoint.check_layout(2)
    with pytest.raises(ResnapshotRequired) as error:
        checkpoint.check_layout(3)
    assert (error.value.token_layout, error.value.current_layout) == (2, 3)
    PartitionedCheckpoint(2).check_layout(3)  # No progress to translate.

    checkpoint.ensure_within({"tenant-a", "tenant-b"})
    with pytest.raises(InvalidCheckpoint, match="unauthorized"):
        checkpoint.ensure_within({"tenant-b"})


def test_legacy_cursor_maps_to_a_single_partition():
    checkpoint = PartitionedCheckpoint.from_legacy(42, partition="default", layout=1)
    assert dict(checkpoint.offsets) == {"default": 42}
    assert PartitionedCheckpoint.from_legacy(0, partition="default", layout=1) == (
        PartitionedCheckpoint(1)
    )


# Ownership


def test_handoff_fences_the_previous_owner():
    ownership = OwnershipMap().assign("p1", "worker-a").assign("p2", "worker-a")
    old = ownership.token("p1", "worker-a")
    unaffected = ownership.token("p2", "worker-a")
    moved = ownership.assign("p1", "worker-b")

    assert moved.version == ownership.version + 1
    assert moved.owner_of("p1") == "worker-b"
    with pytest.raises(StaleOwner):
        moved.check(old)
    moved.check(moved.token("p1", "worker-b"))
    moved.check(unaffected)  # Moving p1 does not fence p2.
    ownership.check(old)  # The old map value itself is unchanged.


def test_reassigning_same_owner_fences_its_earlier_incarnation():
    ownership = OwnershipMap().assign("p1", "worker-a")
    before = ownership.token("p1", "worker-a")
    restarted = ownership.assign("p1", "worker-a")
    assert restarted.token("p1", "worker-a").epoch == before.epoch + 1
    with pytest.raises(StaleOwner):
        restarted.check(before)


def test_ownership_refuses_non_owners_and_unknown_partitions():
    ownership = OwnershipMap().assign("p1", "worker-a")
    with pytest.raises(StaleOwner):
        ownership.token("p1", "worker-b")
    with pytest.raises(StaleOwner):
        ownership.token("p9", "worker-a")
    with pytest.raises(StaleOwner):
        ownership.check(FencingToken("p9", "worker-a", 1))
    with pytest.raises(ValueError):
        ownership.assign("", "worker-a")
    with pytest.raises(ValueError):
        OwnershipMap(version=-1)


# Routing


@dataclass
class Principal:
    tenant: str


def mutation(entity_id="1", **kwargs):
    return Mutation(
        mutation_id=uuid4(),
        client_id="device",
        entity="tasks",
        entity_id=entity_id,
        operation="create",
        created_at=datetime.now(UTC),
        **kwargs,
    )


def test_router_uses_the_authorized_principal():
    # The payload's tenant is client-supplied and must be ignored.
    router = PartitionRouter(lambda principal, _: f"tenant:{principal.tenant}")
    batch = [mutation("1", payload={"tenant": "evil"}), mutation("2")]
    routed = router.route(Principal("acme"), batch)
    assert routed.partition == "tenant:acme"
    assert routed.mutations == tuple(batch)


def test_router_rejects_cross_partition_and_invalid_batches():
    router = PartitionRouter(lambda _, item: f"p{stable_partition(item.entity_id, 64)}")
    keys = [str(i) for i in range(50)]
    assert len({stable_partition(key, 64) for key in keys}) > 1
    with pytest.raises(CrossPartitionBatch):
        router.route(None, [mutation(key) for key in keys])
    with pytest.raises(ValueError, match="empty"):
        router.route(None, [])
    with pytest.raises(ValueError, match="nonempty partition"):
        PartitionRouter(lambda *_: "").route(None, [mutation()])


def test_stable_partition_is_deterministic_and_bounded():
    # Fixed expectations: these must never change, or data would move.
    assert [stable_partition(k, 16) for k in ("tenant-a", "tenant-b", "tenant-c")] == [
        15,
        0,
        14,
    ]
    assert all(0 <= stable_partition(str(i), 7) < 7 for i in range(200))
    with pytest.raises(ValueError):
        stable_partition("x", 0)
