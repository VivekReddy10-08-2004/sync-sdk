"""Contracts between the relay, the committed change feed, and a broker."""

from collections.abc import Sequence
from typing import Protocol

from ..models import ChangeBatch
from .envelope import EventEnvelope


class ChangeSource(Protocol):
    """The committed change feed. ``SyncGateway`` and every ``GatewayStore`` fit."""

    async def get_changes(self, cursor: int, limit: int) -> ChangeBatch: ...


class EventPublisher(Protocol):
    """Deliver events to a broker, in order.

    Return only after the broker acknowledged every event. Raise if any event
    was not acknowledged; the relay then retries the whole page, so earlier
    events may be delivered again.
    """

    async def publish(self, events: Sequence[tuple[str, EventEnvelope]]) -> None: ...


class RelayCheckpointStore(Protocol):
    """Durable publication progress, one cursor per relay name."""

    async def load(self, relay: str) -> int:
        """Return the saved cursor, or 0 when the relay has never run."""
        ...

    async def save(self, relay: str, cursor: int) -> None:
        """Persist the cursor. Must refuse to move it backwards."""
        ...


class CheckpointRegression(ValueError):
    """A relay tried to move its checkpoint backwards."""
