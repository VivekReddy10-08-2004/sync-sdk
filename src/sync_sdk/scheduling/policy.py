"""Pure scheduling rules for the durable outbox.

Nothing here performs I/O. A store loads its pending items, calls
``classify`` or ``select_batch`` with the current time, and dispatches the
result. Keeping the rules pure makes them deterministic under test and lets
another store implementation reuse them unchanged.
"""

import heapq
import json
import math
from collections.abc import Collection, Sequence
from dataclasses import asdict, dataclass, field
from typing import Literal
from uuid import UUID

ItemState = Literal["ready", "deferred", "blocked", "queued_behind", "quarantined"]
"""Why an unresolved item is or is not eligible.

``ready``: may be dispatched now. ``deferred``: its ``not_before`` time has
not passed. ``blocked``: a prerequisite has not been applied. ``queued_behind``:
an earlier item for the same record is not ready, so causal order holds it.
``quarantined``: held by the application until released or cancelled.
"""


@dataclass(frozen=True)
class QueueItem:
    """Scheduling view of one unresolved (pending or quarantined) mutation."""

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
    quarantined: bool = False
    """Held by the application. Never sent, and holds later items of its record."""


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
    """Return the state of every unresolved item.

    ``items`` must be the complete set of pending and quarantined items, since
    a quarantined item still holds its record. ``applied`` holds the IDs of
    mutations whose authoritative result is ``applied``; a dependency on
    anything else (pending, conflict, rejected, cancelled, quarantined) is
    unsatisfied.
    """
    states: dict[UUID, ItemState] = {}
    held_domains: set[tuple[str, str]] = set()
    for item in sorted(items, key=lambda item: item.position):
        if item.quarantined:
            state: ItemState = "quarantined"
        elif not all(prerequisite in applied for prerequisite in item.depends_on):
            state = "blocked"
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


def stalled(items: Sequence[QueueItem], *, applied: Collection[UUID]) -> set[UUID]:
    """Return the items that cannot be sent until someone acts.

    An item is stalled when it is quarantined; when a prerequisite can never
    be applied (it ended in conflict, rejection, or cancellation, so it is no
    longer in ``items``) or is itself stalled; or when an earlier item for the
    same record is stalled. Waiting for time or for a healthy prerequisite is
    not stalling. The result does not depend on the current time.
    """
    unresolved = {item.mutation_id for item in items}
    result: set[UUID] = set()
    stalled_domains: set[tuple[str, str]] = set()
    # Prerequisites and earlier record items always have smaller positions.
    for item in sorted(items, key=lambda item: item.position):
        if (
            item.quarantined
            or item.domain in stalled_domains
            or any(
                prerequisite not in applied
                and (prerequisite not in unresolved or prerequisite in result)
                for prerequisite in item.depends_on
            )
        ):
            result.add(item.mutation_id)
            stalled_domains.add(item.domain)
    return result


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
    priorities = effective_priorities(items, now=now, policy=policy)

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
                (-priorities[item.mutation_id], item.position, domain, index),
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


def effective_priorities(
    items: Sequence[QueueItem],
    *,
    now: float,
    policy: SchedulingPolicy | None = None,
) -> dict[UUID, int]:
    """Return aged priorities after inheritance through queue ordering.

    A prerequisite, and an earlier mutation for the same record, temporarily
    inherits the highest priority of work it holds. Values are recalculated
    from the unresolved queue, so inheritance disappears when the dependent
    is settled.
    """
    policy = policy or SchedulingPolicy()
    ordered = sorted(items, key=lambda item: item.position)
    priorities = {
        item.mutation_id: policy.effective_priority(item, now) for item in ordered
    }
    by_id = {item.mutation_id: item for item in ordered}
    previous: dict[tuple[str, str], UUID] = {}
    predecessors: dict[UUID, set[UUID]] = {}
    for item in ordered:
        predecessors[item.mutation_id] = {
            prerequisite for prerequisite in item.depends_on if prerequisite in by_id
        }
        if item.domain in previous:
            predecessors[item.mutation_id].add(previous[item.domain])
        previous[item.domain] = item.mutation_id
    for item in reversed(ordered):
        for prerequisite in predecessors[item.mutation_id]:
            priorities[prerequisite] = max(
                priorities[prerequisite], priorities[item.mutation_id]
            )
    return priorities


@dataclass(frozen=True)
class QueueSummary:
    """Counts of outbox items by scheduling state at one point in time."""

    ready: int = 0
    deferred: int = 0
    blocked: int = 0
    queued_behind: int = 0
    quarantined: int = 0
    stalled: int = 0
    """Pending items that cannot be sent until someone acts (see ``stalled()``).

    They are also counted in ``blocked`` or ``queued_behind``.
    """
    dependency_failed: int = 0
    """Pending items transitively held by a terminal prerequisite failure."""
    dispatched_unacknowledged: int = 0
    """Pending items sent at least once without a result: possibly committed."""

    @property
    def pending(self) -> int:
        """Pending items, excluding quarantined ones."""
        return self.ready + self.deferred + self.blocked + self.queued_behind


@dataclass(frozen=True)
class BlockedMutation:
    """A pending mutation held by prerequisites that are not applied."""

    mutation_id: UUID
    prerequisites: dict[UUID, str]
    """Each unsatisfied prerequisite and its outbox status."""
    needs_resolution: bool
    """True when the mutation is stalled: a prerequisite, directly or through
    its own prerequisites or record order, cannot be applied without action."""
    dependency_failures: dict[UUID, str | None] = field(default_factory=dict)
    """Terminal prerequisite IDs and their gateway or local failure reason."""

    @property
    def state(self) -> Literal["blocked", "dependency_failed"]:
        return "dependency_failed" if self.dependency_failures else "blocked"


@dataclass(frozen=True)
class MutationDiagnostic:
    """Payload-free scheduling details for one durable mutation."""

    mutation_id: UUID
    status: str
    scheduling_state: str
    original_priority: int
    effective_priority: int
    explicit_dependencies: frozenset[UUID]
    inferred_dependencies: frozenset[UUID]
    unresolved_prerequisites: dict[UUID, str]
    dependency_failures: dict[UUID, str | None]
    attempts: int
    dispatch_count: int
    not_before: float
    enqueued_at: float
    waited_seconds: float
    last_error: str | None
    schema_version: int | None
    needs_resolution: bool = False


class DiagnosticPage[T: (MutationDiagnostic, BlockedMutation)](list[T]):
    """List-compatible diagnostics with explicit coverage and a resume position."""

    def __init__(self) -> None:
        super().__init__()
        self.truncation_reasons: tuple[str, ...] = ()
        self.next_position: int | None = None

    @property
    def complete(self) -> bool:
        return not self.truncation_reasons

    @staticmethod
    def _record_json(record: T) -> dict:
        result = asdict(record)
        for key, value in result.items():
            if isinstance(value, dict):
                result[key] = {str(item): reason for item, reason in value.items()}
            elif isinstance(value, frozenset):
                result[key] = sorted(map(str, value))
            elif isinstance(value, UUID):
                result[key] = str(value)
        return result

    @staticmethod
    def _record_bytes(record: T) -> int:
        return len(json.dumps(DiagnosticPage._record_json(record), ensure_ascii=True))

    def to_dict(self) -> dict:
        """Serialize the records together with their coverage metadata."""
        return {
            "complete": self.complete,
            "truncation_reasons": self.truncation_reasons,
            "next_position": self.next_position,
            "records": [self._record_json(record) for record in self],
        }
