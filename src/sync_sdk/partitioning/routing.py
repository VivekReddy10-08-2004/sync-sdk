"""Route a pushed batch to exactly one partition, using authorized context.

The partition comes from the host's resolver, which receives the caller's
authenticated principal. Never derive it from a client-supplied field alone:
a client could then write into another tenant's partition.
"""

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from ..models import Mutation


class CrossPartitionBatch(ValueError):
    """A batch spans partitions; atomic batches cannot cross partitions."""


def stable_partition(key: str, count: int) -> int:
    """Map ``key`` to ``0..count-1`` identically on every process and run.

    Uses BLAKE2b, not ``hash()``, which is randomized per process.
    """
    if count < 1:
        raise ValueError("count must be at least 1")
    digest = hashlib.blake2b(key.encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big") % count


@dataclass(frozen=True)
class RoutedBatch:
    partition: str
    mutations: tuple[Mutation, ...]


class PartitionRouter[Principal]:
    """Resolve each mutation's partition and require one per batch."""

    def __init__(self, resolve: Callable[[Principal, Mutation], str]):
        self.resolve = resolve

    def route(self, principal: Principal, mutations: Sequence[Mutation]) -> RoutedBatch:
        if not mutations:
            raise ValueError("Cannot route an empty batch")
        partitions: set[str] = set()
        for mutation in mutations:
            partition = self.resolve(principal, mutation)
            if not isinstance(partition, str) or not partition:
                raise ValueError("The resolver must return a nonempty partition name")
            partitions.add(partition)
        if len(partitions) != 1:
            raise CrossPartitionBatch(
                f"Batch spans partitions {sorted(partitions)}; send one batch per "
                "partition or co-locate the records"
            )
        return RoutedBatch(partitions.pop(), tuple(mutations))
