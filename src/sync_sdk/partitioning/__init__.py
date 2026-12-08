"""Building blocks for partitioned sync: checkpoints, ownership, routing.

These are not yet wired into the gateway or client; see
docs/partitioning.md for the plan.
"""

from .checkpoint import (
    TOKEN_PREFIX,
    InvalidCheckpoint,
    PartitionedCheckpoint,
    ResnapshotRequired,
)
from .ownership import Assignment, FencingToken, OwnershipMap, StaleOwner
from .routing import CrossPartitionBatch, PartitionRouter, RoutedBatch, stable_partition

__all__ = [
    "TOKEN_PREFIX",
    "Assignment",
    "CrossPartitionBatch",
    "FencingToken",
    "InvalidCheckpoint",
    "OwnershipMap",
    "PartitionRouter",
    "PartitionedCheckpoint",
    "ResnapshotRequired",
    "RoutedBatch",
    "StaleOwner",
    "stable_partition",
]
