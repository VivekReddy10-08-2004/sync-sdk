"""Single write authority per partition, with fencing on handoff.

Every partition has one owner and an epoch that increases each time ownership
changes. A writer holds a ``FencingToken`` and presents it with every write.
After a handoff the old token's epoch is stale, so the old writer is refused
even if it is still running.

This module decides who may write. To be safe against a paused or partitioned
writer, the storage adapter must also compare the token's epoch with an epoch
stored in the same database transaction as the write.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType


class StaleOwner(Exception):
    """The presented token no longer grants write authority."""


@dataclass(frozen=True)
class Assignment:
    owner: str
    epoch: int


@dataclass(frozen=True)
class FencingToken:
    partition: str
    owner: str
    epoch: int


@dataclass(frozen=True)
class OwnershipMap:
    """Immutable, versioned partition ownership.

    ``version`` increases with every change to the map, so a newer map can be
    told apart from an older copy.
    """

    version: int = 0
    assignments: Mapping[str, Assignment] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.version < 0:
            raise ValueError("version must not be negative")
        object.__setattr__(
            self, "assignments", MappingProxyType(dict(self.assignments))
        )

    def owner_of(self, partition: str) -> str | None:
        assignment = self.assignments.get(partition)
        return assignment.owner if assignment else None

    def assign(self, partition: str, owner: str) -> "OwnershipMap":
        """Return a new map with ``partition`` owned by ``owner``.

        The partition's epoch increases even when the owner is unchanged, so
        a restarted owner can fence its own earlier incarnation.
        """
        if not partition or not owner:
            raise ValueError("partition and owner must be nonempty")
        previous = self.assignments.get(partition)
        epoch = previous.epoch + 1 if previous else 1
        return OwnershipMap(
            self.version + 1,
            {**self.assignments, partition: Assignment(owner, epoch)},
        )

    def token(self, partition: str, owner: str) -> FencingToken:
        """Issue the current token for ``owner``; refuse anyone else."""
        assignment = self.assignments.get(partition)
        if assignment is None or assignment.owner != owner:
            raise StaleOwner(f"{owner} does not own partition {partition}")
        return FencingToken(partition, owner, assignment.epoch)

    def check(self, token: FencingToken) -> None:
        """Raise ``StaleOwner`` unless ``token`` is current for its partition."""
        assignment = self.assignments.get(token.partition)
        if assignment is None or (assignment.owner, assignment.epoch) != (
            token.owner,
            token.epoch,
        ):
            raise StaleOwner(
                f"Token for partition {token.partition} at epoch {token.epoch} "
                "is no longer current"
            )
