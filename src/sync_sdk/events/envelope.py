"""Versioned envelope for committed changes published to an event broker."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Final, Literal
from uuid import UUID, uuid5

from pydantic import BaseModel

from ..models import Change

SCHEMA_VERSION: Final = "sync.change.v1"

# Fixed namespace so every relay derives the same event ID for a change.
_EVENT_NAMESPACE = uuid5(UUID(int=0), "offline-sync-sdk/events")


def event_id(dataset: str, sequence: int) -> UUID:
    """Deterministic ID: republishing a change always yields the same ID."""
    return uuid5(_EVENT_NAMESPACE, f"{dataset}:{sequence}")


class EventEnvelope(BaseModel):
    """One committed change, as consumers receive it.

    ``payload`` holds only fields approved for publication; it is ``None``
    when the rule publishes a reference only. Consumers fetch details from
    the source of truth if they need more.
    """

    event_id: UUID
    schema_version: Literal["sync.change.v1"] = SCHEMA_VERSION
    dataset: str
    partition_key: str
    """``entity:entity_id``. Order is preserved per key, not globally."""
    entity: str
    entity_id: str
    operation: Literal["create", "update", "delete"]
    version: int
    sequence: int
    committed_at: datetime
    payload: dict[str, Any] | None = None


@dataclass(frozen=True)
class EntityEvents:
    """Publication rule for one entity."""

    topic: str | None = None
    """Topic for this entity; ``None`` uses the relay's default topic."""
    payload_fields: frozenset[str] = field(default_factory=frozenset)
    """Payload fields approved for publication. Empty: reference only."""


@dataclass(frozen=True)
class EventRules:
    """Which committed changes are published, where, and with what payload.

    Only entities listed in ``entities`` are published, unless
    ``publish_unlisted`` is set, in which case unlisted entities are
    published as references without payload.
    """

    dataset: str
    default_topic: str
    entities: Mapping[str, EntityEvents] = field(default_factory=dict)
    publish_unlisted: bool = False

    def __post_init__(self) -> None:
        if not self.dataset or not self.default_topic:
            raise ValueError("dataset and default_topic must be nonempty")
        if any(rule.topic == "" for rule in self.entities.values()):
            raise ValueError("An entity topic must be nonempty or None")

    def route(self, change: Change) -> tuple[str, EventEnvelope] | None:
        """Return ``(topic, envelope)`` for a change, or ``None`` to skip it."""
        rule = self.entities.get(change.entity)
        if rule is None:
            if not self.publish_unlisted:
                return None
            rule = EntityEvents()
        payload = None
        if rule.payload_fields and change.operation != "delete":
            payload = {
                name: value
                for name, value in change.payload.items()
                if name in rule.payload_fields
            }
        envelope = EventEnvelope(
            event_id=event_id(self.dataset, change.sequence),
            dataset=self.dataset,
            partition_key=f"{change.entity}:{change.entity_id}",
            entity=change.entity,
            entity_id=change.entity_id,
            operation=change.operation,
            version=change.version,
            sequence=change.sequence,
            committed_at=change.created_at,
            payload=payload,
        )
        return rule.topic or self.default_topic, envelope
