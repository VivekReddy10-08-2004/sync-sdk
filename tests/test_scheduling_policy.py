from uuid import UUID, uuid4

import pytest

from sync_sdk.scheduling import (
    QueueItem,
    SchedulingPolicy,
    classify,
    effective_priorities,
    select_batch,
    stalled,
)


def item(position, domain="a", **kwargs):
    return QueueItem(
        position=position,
        mutation_id=kwargs.pop("mutation_id", uuid4()),
        domain=("task", domain),
        scope=kwargs.pop("scope", "task"),
        **kwargs,
    )


def positions(items):
    return [entry.position for entry in items]


def test_default_policy_is_enqueue_order():
    items = [item(1, "a"), item(2, "b"), item(3, "a"), item(4, "c")]
    assert positions(select_batch(items, now=0, limit=10, applied=())) == [1, 2, 3, 4]


def test_limit_bounds_the_batch():
    items = [item(position, str(position)) for position in range(1, 6)]
    assert positions(select_batch(items, now=0, limit=2, applied=())) == [1, 2]
    with pytest.raises(ValueError, match="limit"):
        select_batch(items, now=0, limit=0, applied=())


def test_priority_reorders_domains_but_never_within_a_domain():
    items = [item(1, "a"), item(2, "b", priority=1), item(3, "a", priority=5)]
    # Position 3 boosts its same-record predecessor, but cannot overtake it.
    assert positions(select_batch(items, now=0, limit=10, applied=())) == [1, 3, 2]


def test_priority_is_inherited_transitively_and_through_record_order():
    root = item(1, "root", priority=1)
    middle = item(
        2, "middle", priority=2, depends_on=frozenset({root.mutation_id})
    )
    urgent = item(
        3, "urgent", priority=50, depends_on=frozenset({middle.mutation_id})
    )
    earlier_same_record = item(4, "same", priority=0)
    later_same_record = item(5, "same", priority=40)
    unrelated = item(6, "other", priority=10)
    priorities = effective_priorities(
        [root, middle, urgent, earlier_same_record, later_same_record, unrelated],
        now=0,
    )
    assert priorities[root.mutation_id] == priorities[middle.mutation_id] == 50
    assert priorities[earlier_same_record.mutation_id] == 40
    assert effective_priorities([root], now=0)[root.mutation_id] == 1
    assert positions(
        select_batch(
            [root, middle, urgent, earlier_same_record, later_same_record, unrelated],
            now=0,
            limit=3,
            applied=(),
        )
    ) == [1, 4, 5]


def test_deferred_item_holds_later_items_for_the_same_record():
    items = [item(1, "a", not_before=50), item(2, "a"), item(3, "b")]
    states = classify(items, now=10, applied=())
    assert [states[entry.mutation_id] for entry in items] == [
        "deferred",
        "queued_behind",
        "ready",
    ]
    assert positions(select_batch(items, now=10, limit=10, applied=())) == [3]
    assert positions(select_batch(items, now=50, limit=10, applied=())) == [1, 2, 3]


def test_dependency_blocks_until_prerequisite_is_applied():
    prerequisite = UUID(int=1)
    items = [item(2, "order", depends_on=frozenset({prerequisite})), item(3, "x")]
    assert positions(select_batch(items, now=0, limit=10, applied=())) == [3]
    assert classify(items, now=0, applied=())[items[0].mutation_id] == "blocked"
    assert positions(select_batch(items, now=0, limit=10, applied={prerequisite})) == [
        2,
        3,
    ]


def test_blocked_takes_precedence_over_deferred():
    entry = item(1, depends_on=frozenset({UUID(int=1)}), not_before=99)
    assert classify([entry], now=0, applied=())[entry.mutation_id] == "blocked"


def test_aging_prevents_starvation():
    policy = SchedulingPolicy(aging_interval=10)
    old = item(1, "old", priority=0, enqueued_at=0)
    new = item(2, "new", priority=3, enqueued_at=100)
    assert positions(
        select_batch([old, new], now=105, limit=1, applied=(), policy=policy)
    ) == [1]
    assert positions(select_batch([old, new], now=105, limit=1, applied=())) == [2]


def test_max_per_scope_caps_one_scope_per_batch():
    policy = SchedulingPolicy(max_per_scope=2)
    items = [
        item(1, "a", scope="tenant-1"),
        item(2, "b", scope="tenant-1"),
        item(3, "c", scope="tenant-1"),
        item(4, "d", scope="tenant-2"),
    ]
    assert positions(
        select_batch(items, now=0, limit=10, applied=(), policy=policy)
    ) == [1, 2, 4]


@pytest.mark.parametrize(
    "options",
    [
        {"aging_interval": 0},
        {"aging_interval": -1},
        {"aging_interval": float("inf")},
        {"max_per_scope": 0},
    ],
)
def test_policy_rejects_invalid_limits(options):
    with pytest.raises(ValueError):
        SchedulingPolicy(**options)


def test_quarantined_item_holds_its_domain_and_is_never_selected():
    held = item(1, "a", quarantined=True)
    later, other = item(2, "a"), item(3, "b")
    states = classify([held, later, other], now=0, applied=())
    assert [states[i.mutation_id] for i in (held, later, other)] == [
        "quarantined",
        "queued_behind",
        "ready",
    ]
    assert positions(
        select_batch([held, later, other], now=0, limit=9, applied=())
    ) == [3]


def test_stalled_follows_dependencies_and_record_order():
    failed = UUID(int=1)  # Not unresolved and not applied: it failed.
    root = item(1, "a", depends_on=frozenset({failed}))
    behind_root = item(2, "a")
    child = item(3, "b", depends_on=frozenset({behind_root.mutation_id}))
    deferred = item(4, "c", not_before=99)
    waits = item(5, "d", depends_on=frozenset({deferred.mutation_id}))
    result = stalled([root, behind_root, child, deferred, waits], applied=())
    assert result == {root.mutation_id, behind_root.mutation_id, child.mutation_id}
    assert stalled([root], applied={failed}) == set()
