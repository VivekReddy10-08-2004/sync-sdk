"""Pure scheduling rules for the durable outbox.

Nothing here performs I/O. A store loads its pending items, calls
``classify`` or ``select_batch`` with the current time, and dispatches the
result. Keeping the rules pure makes them deterministic under test and lets
another store implementation reuse them unchanged.
"""

import heapq
import math
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from typing import Literal
from uuid import UUID

ItemState = Literal["ready", "deferred", "blocked", "queued_behind"]
"""Why a pending item is or is not eligible.

``ready``: may be dispatched now. ``deferred``: its ``not_before`` time has
not passed. ``blocked``: a prerequisite has not been applied. ``queued_behind``:
an earlier item for the same record is not ready, so causal order holds it.
"""


@dataclass(frozen=True)
class QueueItem:
    """Scheduling view of one pending outbox mutation."""

    position: int
    """Enqueue order; unique and increasing."""
    mutation_id: UUID
    domain: tuple[str, str]
    """Ordering domain, ``(entity, entity_id)``. Order is preserved within it."""
    scope: str
    """Fairness scope, such as an entity, tenant, or producer."""
    priority: int = 0
    not_before: float = 0.0
    enqueued_at: float = 0.0
    depends_on: frozenset[UUID] = field(default_factory=frozenset)


@dataclass(frozen=True)
class SchedulingPolicy:
    """Optional rules applied on top of causal FIFO order.

    The default policy is plain FIFO: with every item at priority 0, ready,
    and free of dependencies, ``select_batch`` returns items in enqueue order.
    """

    aging_interval: float | None = None
    """Seconds of waiting that add 1 to an item's effective priority.

    Use it with priorities to prevent starvation. ``None`` disables aging.
    """
    max_per_scope: int | None = None
    """Most items one scope may contribute to a single batch. ``None``: no cap."""

    def __post_init__(self) -> None:
        if self.aging_interval is not None and not (
            math.isfinite(self.aging_interval) and self.aging_interval > 0
        ):
            raise ValueError("aging_interval must be a positive number of seconds")
        if self.max_per_scope is not None and self.max_per_scope < 1:
            raise ValueError("max_per_scope must be at least 1")

    def effective_priority(self, item: QueueItem, now: float) -> int:
        if self.aging_interval is None:
            return item.priority
        waited = max(0.0, now - item.enqueued_at)
        return item.priority + int(waited // self.aging_interval)


def classify(
    items: Sequence[QueueItem], *, now: float, applied: Collection[UUID]
) -> dict[UUID, ItemState]:
    """Return the state of every pending item.

    ``items`` must be the complete set of pending items. ``applied`` holds the
    IDs of mutations whose authoritative result is ``applied``; a dependency on
    anything else (pending, conflict, rejected, cancelled, quarantined) is
    unsatisfied.
    """
    states: dict[UUID, ItemState] = {}
    held_domains: set[tuple[str, str]] = set()
    for item in sorted(items, key=lambda item: item.position):
        if not all(prerequisite in applied for prerequisite in item.depends_on):
            state: ItemState = "blocked"
        elif item.not_before > now:
            state = "deferred"
        elif item.domain in held_domains:
            state = "queued_behind"
        else:
            state = "ready"
        if state != "ready":
            held_domains.add(item.domain)
        states[item.mutation_id] = state
    return states


def select_batch(
    items: Sequence[QueueItem],
    *,
    now: float,
    limit: int,
    applied: Collection[UUID],
    policy: SchedulingPolicy | None = None,
) -> list[QueueItem]:
    """Choose up to ``limit`` ready items, in the order they must be sent.

    Within an ordering domain, items keep enqueue order and stop at the first
    item that is not ready. Across domains, the next item is the one with the
    highest effective priority, then the lowest position. A scope that reached
    ``max_per_scope`` contributes nothing more to this batch.

    A dependent item is ready only after its prerequisites are applied, so a
    prerequisite and its dependent are never in the same batch.
    """
    if limit < 1:
        raise ValueError("limit must be at least 1")
    policy = policy or SchedulingPolicy()
    states = classify(items, now=now, applied=applied)

    lanes: dict[tuple[str, str], list[QueueItem]] = {}
    for item in sorted(items, key=lambda item: item.position):
        if states[item.mutation_id] == "ready":
            lanes.setdefault(item.domain, []).append(item)

    heap: list[tuple[int, int, tuple[str, str], int]] = []

    def push(domain: tuple[str, str], index: int) -> None:
        lane = lanes[domain]
        if index < len(lane):
            item = lane[index]
            heapq.heappush(
                heap,
                (-policy.effective_priority(item, now), item.position, domain, index),
            )

    for domain in lanes:
        push(domain, 0)

    selected: list[QueueItem] = []
    per_scope: dict[str, int] = {}
    while heap and len(selected) < limit:
        _, _, domain, index = heapq.heappop(heap)
        item = lanes[domain][index]
        used = per_scope.get(item.scope, 0)
        if policy.max_per_scope is not None and used >= policy.max_per_scope:
            # The rest of this lane is behind a capped item; skip the lane.
            continue
        per_scope[item.scope] = used + 1
        selected.append(item)
        push(domain, index + 1)
    return selected


@dataclass(frozen=True)
class QueueSummary:
    """Counts of outbox items by scheduling state at one point in time."""

    ready: int = 0
    deferred: int = 0
    blocked: int = 0
    queued_behind: int = 0
    quarantined: int = 0
    dispatched_unacknowledged: int = 0
    """Pending items sent at least once without a result: possibly committed."""

    @property
    def pending(self) -> int:
        """Items that will be sent without operator action."""
        return self.ready + self.deferred + self.blocked + self.queued_behind


@dataclass(frozen=True)
class BlockedMutation:
    """A pending mutation held by prerequisites that are not applied."""

    mutation_id: UUID
    prerequisites: dict[UUID, str]
    """Each unsatisfied prerequisite and its outbox status."""

    @property
    def needs_resolution(self) -> bool:
        """True when a prerequisite can no longer become applied on its own."""
        return any(status != "pending" for status in self.prerequisites.values())
