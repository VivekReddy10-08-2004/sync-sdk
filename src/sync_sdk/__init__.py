from .client import SyncClient, SyncReport
from .gateway import SyncGateway
from .models import Change, ChangeBatch, Mutation, MutationResult
from .ports import (
    DispatchTracking,
    GatewayStore,
    GatewayTransaction,
    LocalStore,
    MutationRejected,
    QueueFull,
    RetryableError,
    SyncTransport,
)
from .registry import Entity, EntityRegistry
from .scheduling import (
    BlockedMutation,
    MutationDiagnostic,
    QueueSummary,
    SchedulingPolicy,
)
from .store import ForeignKey, SQLiteStore
from .telemetry import NoOpTelemetry, PipelineTelemetry

__all__ = [
    "BlockedMutation",
    "Change",
    "ChangeBatch",
    "DispatchTracking",
    "Entity",
    "EntityRegistry",
    "ForeignKey",
    "GatewayStore",
    "GatewayTransaction",
    "LocalStore",
    "Mutation",
    "MutationDiagnostic",
    "MutationRejected",
    "MutationResult",
    "NoOpTelemetry",
    "PipelineTelemetry",
    "QueueFull",
    "QueueSummary",
    "RetryableError",
    "SQLiteStore",
    "SchedulingPolicy",
    "SyncClient",
    "SyncGateway",
    "SyncReport",
    "SyncTransport",
]


def main() -> None:
    print("Use SyncClient and SQLiteStore to connect to a sync gateway.")
