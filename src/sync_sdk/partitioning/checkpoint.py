"""Versioned, opaque pull checkpoint holding one offset per partition.

The token replaces the single integer cursor for partitioned feeds. It is
opaque to clients but not secret or trusted: a gateway must check every
partition in it against what the caller is authorized to read, and must
refuse a token from another partition layout instead of translating it.
"""

import base64
import binascii
import json
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

TOKEN_PREFIX = "p1."
"""Format marker. A new token format gets a new prefix."""

_MAX_TOKEN_LENGTH = 65_536


class InvalidCheckpoint(ValueError):
    """The token is malformed, tampered with, or not allowed for this caller."""


class ResnapshotRequired(Exception):
    """The token belongs to another partition layout; the client must resync.

    Offsets are only meaningful within the layout that produced them.
    """

    def __init__(self, token_layout: int, current_layout: int):
        super().__init__(
            f"Checkpoint is for partition layout {token_layout}; "
            f"the current layout is {current_layout}"
        )
        self.token_layout = token_layout
        self.current_layout = current_layout


@dataclass(frozen=True)
class PartitionedCheckpoint:
    """Immutable per-partition pull progress within one partition layout."""

    layout: int
    """Version of the partition layout (the set of partitions)."""
    offsets: Mapping[str, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if isinstance(self.layout, bool) or not isinstance(self.layout, int):
            raise InvalidCheckpoint("layout must be an integer")
        if self.layout < 0:
            raise InvalidCheckpoint("layout must not be negative")
        clean: dict[str, int] = {}
        for partition, offset in self.offsets.items():
            if not isinstance(partition, str) or not partition:
                raise InvalidCheckpoint("Partition names must be nonempty strings")
            if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
                raise InvalidCheckpoint("Offsets must be non-negative integers")
            if offset:
                clean[partition] = offset
        # Zero offsets are dropped so equal progress has one representation.
        object.__setattr__(
            self, "offsets", MappingProxyType(dict(sorted(clean.items())))
        )

    def offset(self, partition: str) -> int:
        """Last applied sequence in ``partition``; 0 if none."""
        return self.offsets.get(partition, 0)

    def advance(self, partition: str, offset: int) -> "PartitionedCheckpoint":
        """Return a copy with ``partition`` moved forward to ``offset``."""
        current = self.offset(partition)
        if offset < current:
            raise InvalidCheckpoint(
                f"Offset for {partition} cannot move from {current} to {offset}"
            )
        return PartitionedCheckpoint(self.layout, {**self.offsets, partition: offset})

    def check_layout(self, current_layout: int) -> None:
        """Raise ``ResnapshotRequired`` unless the token matches the layout.

        A token with no progress carries nothing to translate and is accepted.
        """
        if self.layout != current_layout and self.offsets:
            raise ResnapshotRequired(self.layout, current_layout)

    def ensure_within(self, allowed: Collection[str]) -> None:
        """Raise ``InvalidCheckpoint`` if the token names a partition not allowed."""
        extra = sorted(set(self.offsets) - set(allowed))
        if extra:
            raise InvalidCheckpoint(f"Checkpoint names unauthorized partitions {extra}")

    def encode(self) -> str:
        """Canonical token: equal checkpoints always encode identically."""
        body = json.dumps(
            {"v": 1, "layout": self.layout, "offsets": dict(self.offsets)},
            sort_keys=True,
            separators=(",", ":"),
        )
        encoded = base64.urlsafe_b64encode(body.encode()).decode().rstrip("=")
        return TOKEN_PREFIX + encoded

    @classmethod
    def decode(
        cls, token: str, *, max_partitions: int = 1024
    ) -> "PartitionedCheckpoint":
        """Parse a token; raise ``InvalidCheckpoint`` for anything unexpected."""
        if not isinstance(token, str) or not token.startswith(TOKEN_PREFIX):
            raise InvalidCheckpoint("Unknown checkpoint format")
        if len(token) > _MAX_TOKEN_LENGTH:
            raise InvalidCheckpoint("Checkpoint is too large")
        payload = token[len(TOKEN_PREFIX) :]
        try:
            raw = base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
            data = json.loads(raw)
        except (
            binascii.Error,
            UnicodeDecodeError,
            ValueError,
            RecursionError,
        ) as error:
            # RecursionError: deeply nested JSON that still fits the size limit.
            raise InvalidCheckpoint("Checkpoint is not valid") from error
        if (
            not isinstance(data, dict)
            or set(data) != {"v", "layout", "offsets"}
            or data["v"] != 1
            or not isinstance(data["offsets"], dict)
        ):
            raise InvalidCheckpoint("Checkpoint is not valid")
        if len(data["offsets"]) > max_partitions:
            raise InvalidCheckpoint("Checkpoint names too many partitions")
        checkpoint = cls(data["layout"], data["offsets"])
        if checkpoint.encode() != token:
            raise InvalidCheckpoint("Checkpoint is not in canonical form")
        return checkpoint

    @classmethod
    def from_legacy(
        cls, cursor: int, *, partition: str, layout: int
    ) -> "PartitionedCheckpoint":
        """Carry a single-feed cursor into a layout with one partition.

        Valid only while that partition's offsets are the old global sequence
        numbers, which is true for the first layout of a migrated feed.
        """
        return cls(layout, {partition: cursor})
