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

    Return only after the broker acknowledged every event. If an event is not
    acknowledged, raise ``PublishFailed`` with the number of events that were,
    so the relay keeps that progress; any other exception makes the relay
    retry the whole page.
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


class PublishFailed(Exception):
    """A publisher stopped after the broker acknowledged the first events.

    ``acknowledged`` counts the events, from the start of the list passed to
    ``publish``, that the broker acknowledged before the failure.
    """

    def __init__(self, acknowledged: int, message: str = "Publishing stopped early"):
        if acknowledged < 0:
            raise ValueError("acknowledged must not be negative")
        super().__init__(f"{message} after {acknowledged} acknowledged events")
        self.acknowledged = acknowledged


class CheckpointRegression(ValueError):
    """A relay tried to move its checkpoint backwards."""
